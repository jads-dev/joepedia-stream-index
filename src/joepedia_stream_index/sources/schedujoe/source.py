import asyncio
import itertools
from collections.abc import Iterable

from ...data import (
    GameStreamTopic,
    OtherStreamTopic,
    PlayState,
    StreamTopic,
    UnknownStreamTopic,
)
from ...util import logging
from ..igdb.data import IGDBSlug, SteamId
from ..igdb.game import GameResolver, IGDBGame
from ..wiki.api import WikiApi
from ..wiki.data import PageTitle
from ..wiki.topics import StreamTopicsProvider
from .api import SchedujoeApi
from .data import ScheduleName
from .format import Category, Game

logger = logging.getLogger()

CACHE_MISS = sentinel("CACHE_MISS")


def play_state(game: Game, default: PlayState) -> PlayState:
    match game.reason:
        case "DROPPED":
            return "Dropped"
        case _:
            return default


def parse_category(
    category: Category, default_play_state: PlayState
) -> Iterable[tuple[ScheduleName, PlayState]]:
    for name, item in category.items():
        if isinstance(item, Game) and not item.hidden:
            yield name, play_state(item, default_play_state)


def games(
    categories: Iterable[Category],
) -> Iterable[tuple[ScheduleName, SteamId | None]]:
    for category in categories:
        for name, item in category.items():
            if isinstance(item, Game) and not item.hidden:
                yield name, item.sid


category_defaults: dict[str, PlayState] = {
    "past_games": "Finished",
    "current": "Is Playing",
    "dated": "Plans to Play",
    "future": "Plans to Play",
    "lock_it_in": "Locked In",
    "unordered": "Plans to Play",
}


class ScheduleSource:
    _topics: tuple[StreamTopic, ...]
    _play_states_by_slug: dict[IGDBSlug, PlayState | None]

    def __init__(
        self,
        schedule_topics: tuple[StreamTopic, ...],
        schedule_names_by_slug: dict[IGDBSlug, ScheduleName],
        play_states_by_schedule_name: dict[ScheduleName, PlayState],
    ):
        self._topics = schedule_topics
        self._play_states_by_slug = {
            slug: play_states_by_schedule_name.get(schedule_name)
            for slug, schedule_name in schedule_names_by_slug.items()
        }

    @property
    def all_topics(self) -> Iterable[StreamTopic]:
        yield from self._topics

    def get_play_state(self, igdb_slug: IGDBSlug) -> PlayState | None:
        return self._play_states_by_slug.get(igdb_slug)


def singleton[Topic](topic: Topic | None) -> Iterable[Topic] | None:
    return (topic,) if topic is not None else None


async def scheduleSource(
    wiki: WikiApi,
    resolver: GameResolver,
    topics: StreamTopicsProvider,
    schedujoeApi: SchedujoeApi,
):
    def new_topic_from_game(
        name: ScheduleName, game: IGDBGame, source: str
    ) -> GameStreamTopic:
        specific = f"{source} “{game.slug}”"
        new_topic = game.to_topic()
        new_topic.schedule_names.add(name)
        return topics.add_or_merge(
            new_topic,
            reason=f"A new name “{name}” was found in the schedule and {specific}.",
        )

    async def new_topics_from_game(
        name: ScheduleName, game: IGDBGame | None, source: str
    ) -> Iterable[GameStreamTopic] | None:
        if game is not None:
            if game.game_type.type == "Bundle":
                bundled_games = await resolver.get_by_bundle(game.slug)
                if all(
                    topics.get_game_topic(bundled_game.slug) is not None
                    for bundled_game in bundled_games
                ):
                    return (
                        new_topic_from_game(
                            name,
                            bundled,
                            f"was a bundle (which {source} “{game.slug}”) which contained",
                        )
                        for bundled in bundled_games
                    )
            return singleton(new_topic_from_game(name, game, source))
        else:
            return None

    async def new_topic_from_wiki(name: ScheduleName) -> Iterable[StreamTopic]:
        simple_title = PageTitle(name)
        if await wiki.exists(simple_title):
            topic = OtherStreamTopic(
                name=name,
                page_name=simple_title,
                schedule_names={name},
            )
            specific = "a wiki page exists by that name"
        else:
            topic = UnknownStreamTopic(
                name=name,
                schedule_names={name},
            )
            specific = "no matching game or wiki page could be found"
        return (
            topics.add_or_merge(
                topic,
                reason=f"A new name “{name}” was found in the schedule and {specific}.",
            ),
        )

    async def lookup_options(name: ScheduleName, steam_id: SteamId | None):
        yield singleton(topics.get_by_schedule_name(name))
        yield (
            await new_topics_from_game(
                name,
                await resolver.get_by_steam_id(steam_id),
                f"had steam ID “{steam_id}” which resolved to",
            )
            if steam_id is not None
            else None
        )
        yield await new_topics_from_game(
            name, await resolver.search(name), "an IGDB search resolved it to"
        )
        yield await new_topic_from_wiki(name)

    async def lookup(
        name: ScheduleName, steam_id: SteamId | None
    ) -> tuple[ScheduleName, Iterable[StreamTopic] | None]:
        async for topic in lookup_options(name, steam_id):
            if topic is not None:
                return name, topic
        logger.warning(f"Could not resolve game from schedule: {name} ({steam_id})")
        return name, None

    schedule = await schedujoeApi.get_schedule()
    steam_ids_by_schedule_name = set(
        games(getattr(schedule, category_name) for category_name in category_defaults)
    )
    play_states_by_schedule_name: dict[ScheduleName, PlayState] = dict(
        itertools.chain.from_iterable(
            parse_category(getattr(schedule, category_name), default_play_state)
            for category_name, default_play_state in category_defaults.items()
        )
    )
    schedule_names_and_topics = await asyncio.gather(
        *(lookup(name, steam_id) for name, steam_id in steam_ids_by_schedule_name)
    )
    schedule_topics = tuple(
        topic
        for _, topics in schedule_names_and_topics
        if topics is not None
        for topic in topics
    )
    schedule_names_by_slug = {
        topic.igdb_slug: name
        for name, topics in schedule_names_and_topics
        if topics is not None
        for topic in topics
        if isinstance(topic, GameStreamTopic)
    }
    return ScheduleSource(
        schedule_topics, schedule_names_by_slug, play_states_by_schedule_name
    )
