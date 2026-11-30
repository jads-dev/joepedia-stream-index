import io
from asyncio import Task, create_task, gather
from collections.abc import Awaitable

from .data import (
    OtherStreamTopic,
    StreamTopic,
    UnknownStreamTopic,
    change_tree,
)
from .processing.game import update_games
from .processing.stream import update_streams
from .sources.igdb.api import IGDBApi
from .sources.igdb.game import GameResolver
from .sources.schedujoe.api import SchedujoeApi
from .sources.schedujoe.source import scheduleSource
from .sources.wiki.api import WikiApi
from .sources.wiki.colors import colors_provider
from .sources.wiki.data import PageTitle
from .sources.wiki.stream_data import stream_data_provider
from .sources.wiki.topics import StreamTopicsProvider, stream_topics_provider
from .spreadsheet.data import SpreadsheetName
from .spreadsheet.parse import parse
from .util import logging

logger = logging.getLogger()


def process_spreadsheet(
    wiki: WikiApi,
    resolver: GameResolver,
    topics: StreamTopicsProvider,
    spreadsheet: bytes,
):
    async def discover_topic(name: SpreadsheetName) -> StreamTopic:
        game = await resolver.search(name)
        if game:
            topic = game.to_topic()
            topic.spreadsheet_names = {name}
            specific = f"an IGDB search resolved it to “{topic.igdb_slug}”"
        else:
            simple_title = PageTitle(name)
            if await wiki.exists(simple_title):
                topic = OtherStreamTopic(
                    name=name,
                    page_name=simple_title,
                    spreadsheet_names={name},
                )
                specific = "a wiki page exists by that name"
            else:
                topic = UnknownStreamTopic(
                    name=name,
                    spreadsheet_names={name},
                )
                specific = "no matching game or wiki page could be found"
        return topics.add_or_merge(
            topic,
            reason=f"A new name “{name}” was found in the spreadsheet and {specific}.",
        )

    spreadsheet_file = io.TextIOWrapper(
        io.BytesIO(spreadsheet), encoding="utf-8", newline=""
    )

    def find_topic(name: SpreadsheetName):
        if name == "":
            raise ValueError("Empty name is not allowed.")
        topic = topics.get_by_spreadsheet_name(name)
        return topic if topic is not None else create_task(discover_topic(name))

    parsed = list(parse(spreadsheet_file, skip_rows=52))
    names = {part.name for (_, parts) in parsed for part in parts}
    stream_topics = {name: find_topic(name) for name in names}

    streams = [
        (stream, tuple((part, stream_topics[part.name]) for part in parts))
        for (stream, parts) in parsed
    ]

    all_topics_found = (
        topic
        for (_, parts) in streams
        for (_, topic) in parts
        if isinstance(topic, Task)
    )

    return gather(*all_topics_found), streams


async def process(
    wiki: WikiApi,
    igdb: IGDBApi,
    schedujoe: SchedujoeApi,
    spreadsheet: Awaitable[bytes],
    *,
    update_only_last_n_streams: int | None = 50,
    check_for_missing_games: bool = False,
    update_existing_games: bool = False,
) -> None:
    stream_data_task = create_task(stream_data_provider(wiki))
    colors_task = create_task(colors_provider(wiki))
    async with (
        GameResolver(igdb) as resolver,
        stream_topics_provider(wiki, resolver) as topics,
    ):
        schedule_source_task = create_task(
            scheduleSource(wiki, resolver, topics, schedujoe)
        )
        all_spreadsheet_topics_found_task, streams = process_spreadsheet(
            wiki, resolver, topics, await spreadsheet
        )
        streams_updated_task = create_task(
            update_streams(
                wiki,
                stream_data_task,
                streams,
                update_only_last_n_streams=update_only_last_n_streams,
            )
        )

        _, schedule_source = await gather(
            all_spreadsheet_topics_found_task,
            schedule_source_task,
        )
        topics.deduplicate_game_page_names()

        (game_changes, stream_changes) = await gather(
            update_games(
                wiki,
                resolver,
                topics,
                schedule_source,
                colors_task,
                check_for_missing_games=check_for_missing_games,
                update_existing_games=update_existing_games,
            ),
            streams_updated_task,
        )

        print("\n".join(change_tree((game_changes, stream_changes))))
