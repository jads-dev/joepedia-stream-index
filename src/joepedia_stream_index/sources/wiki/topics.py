import asyncio
import itertools
from collections import defaultdict
from collections.abc import Awaitable
from contextlib import asynccontextmanager

from pydantic import TypeAdapter

from ...data import (
    GameStreamTopic,
    OtherStreamTopic,
    StreamTopic,
    StreamTopics,
    UnknownStreamTopic,
    UnresolvedGameStreamTopic,
    UnresolvedStreamTopics,
)
from ...spreadsheet.data import SpreadsheetName
from ...util import logging
from ..igdb.data import IGDBSlug
from ..igdb.game import GameResolver
from ..schedujoe.data import ScheduleName
from .api import Json, WikiApi
from .data import PageTitle

stream_topic_content_type = Json(TypeAdapter(UnresolvedStreamTopics))


logger = logging.getLogger()


class StreamTopicsProvider:
    _topics: StreamTopics
    requires_wiki_update: defaultdict[IGDBSlug, set[str]]

    def __init__(self, topics: StreamTopics):
        self._topics = topics
        self.requires_wiki_update = defaultdict(set)

    @property
    def all_topics(self):
        return itertools.chain(
            self._topics.game,
            self._topics.other,
            self._topics.unknown,
        )

    @property
    def games(self):
        return self._topics.game

    def get_by_spreadsheet_name(self, name: SpreadsheetName) -> StreamTopic | None:
        return next(
            (topic for topic in self.all_topics if name in topic.spreadsheet_names),
            None,
        )

    def get_by_schedule_name(self, name: ScheduleName) -> StreamTopic | None:
        return next(
            (topic for topic in self.all_topics if name in topic.schedule_names),
            None,
        )

    def get_game_topic(self, slug: IGDBSlug) -> GameStreamTopic | None:
        return next(
            (topic for topic in self._topics.game if topic.igdb_slug == slug),
            None,
        )

    def get_other_topic(self, page_name: PageTitle) -> OtherStreamTopic | None:
        return next(
            (topic for topic in self._topics.other if topic.page_name == page_name),
            None,
        )

    def get_name_topic(self, name: str) -> UnknownStreamTopic | None:
        return next(
            (topic for topic in self._topics.unknown if topic.name == name),
            None,
        )

    def _add[SpecificStreamTopic: StreamTopic](
        self,
        topic: SpecificStreamTopic,
        *,
        reason: str,
    ) -> SpecificStreamTopic:
        match topic:
            case GameStreamTopic():
                self._topics.game.append(topic)
            case OtherStreamTopic():
                self._topics.other.append(topic)
            case UnknownStreamTopic():
                self._topics.unknown.append(topic)
        self.modified(topic, reason=reason)
        return topic

    def modified(
        self,
        topic: StreamTopic,
        *,
        reason: str,
    ) -> None:
        match topic:
            case GameStreamTopic():
                self.requires_wiki_update[topic.igdb_slug].add(reason)
            case OtherStreamTopic():
                pass
            case UnknownStreamTopic():
                pass

    def _merge[SpecificStreamTopic: StreamTopic](
        self,
        existing: SpecificStreamTopic | None,
        new: SpecificStreamTopic,
        *,
        reason: str,
    ) -> SpecificStreamTopic:
        if existing:
            existing.spreadsheet_names = (
                existing.spreadsheet_names | new.spreadsheet_names
            )
            existing.schedule_names = existing.schedule_names | new.schedule_names
            self.modified(existing, reason=reason)
            return existing
        else:
            return self._add(new, reason=reason)

    def add_or_merge[SpecificStreamTopic: StreamTopic](
        self, topic: SpecificStreamTopic, *, reason: str
    ) -> SpecificStreamTopic:
        match topic:
            case GameStreamTopic():
                return self._merge(
                    self.get_game_topic(topic.igdb_slug), topic, reason=reason
                )
            case OtherStreamTopic():
                return self._merge(
                    self.get_other_topic(topic.page_name), topic, reason=reason
                )
            case UnknownStreamTopic():
                return self._merge(
                    self.get_name_topic(topic.name), topic, reason=reason
                )

    def deduplicate_game_page_names(self) -> None:
        by_page_name = defaultdict[PageTitle, dict[str, GameStreamTopic]](dict)
        for game in self._topics.game:
            by_page_name[game.page_name][game.igdb_slug] = game
        needs_deduplication = [
            sorted(duplicates.values(), key=lambda game: game.year or 0)
            for duplicates in by_page_name.values()
            if len(duplicates) > 1
        ]
        for [_first, *rest] in needs_deduplication:
            for game in rest:
                game.page_name = PageTitle(
                    f"{game.name} ({game.year})", namespace="Game"
                )
                self.modified(
                    game,
                    reason=f"The game name was changed to avoid a conflict with “{_first.igdb_slug}”.",
                )

    def save(self) -> UnresolvedStreamTopics:
        self._topics.find_duplicates()
        return UnresolvedStreamTopics(
            game=list(self._topics.game),
            other=self._topics.other,
            unknown=self._topics.unknown,
        )


@asynccontextmanager
async def stream_topics_provider(wiki: WikiApi, resolver: GameResolver):
    page = await wiki.get(
        PageTitle("Stream Index/topics.json"), stream_topic_content_type
    )
    existing = page.content

    async def resolve(
        game: UnresolvedGameStreamTopic,
    ) -> GameStreamTopic:
        resolved = await resolver.get_by_slug(game.igdb_slug)
        if resolved is not None:
            defaults = resolved.to_topic()
            return GameStreamTopic(
                name=game.name or defaults.name,
                spreadsheet_names=game.spreadsheet_names or defaults.spreadsheet_names,
                schedule_names=game.schedule_names or defaults.schedule_names,
                series=game.series or defaults.series,
                igdb_slug=game.igdb_slug,
                year=game.year or defaults.year,
                page_name=game.page_name or defaults.page_name,
            )
        else:
            raise ValueError(
                f"Could not resolve the provided IGDB slug “{game.igdb_slug}”."
            )

    resolved: list[GameStreamTopic] = []
    unresolved: list[Awaitable[GameStreamTopic]] = []
    for game in existing.game:
        match game:
            case GameStreamTopic():
                resolved.append(game)
            case UnresolvedGameStreamTopic():
                unresolved.append(asyncio.create_task(resolve(game)))

    provider = StreamTopicsProvider(
        StreamTopics(
            game=resolved,
            other=existing.other,
            unknown=existing.unknown,
        )
    )

    for topic in await asyncio.gather(*unresolved):
        _ = provider.add_or_merge(
            topic, reason="The topic was provided unresolved in topics.json."
        )

    yield provider
    await wiki.update(page, provider.save())
