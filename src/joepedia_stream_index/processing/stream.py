from asyncio import Task, gather
from collections.abc import Iterable, Mapping
from dataclasses import replace

from ..data import (
    Change,
    GamePart,
    GameStreamTopic,
    IndexInSeries,
    NonGamePart,
    OtherStreamTopic,
    Part,
    Series,
    SeriesDetail,
    Stream,
    StreamIndex,
    StreamTopic,
    UnknownPart,
    UnknownStreamTopic,
    Vod,
)
from ..sources.wiki.api import WIKITEXT, NoPage, WikiApi
from ..sources.wiki.data import PageTitle
from ..sources.wiki.stream_data import StreamDataProvider
from ..spreadsheet import rows
from .wikitext import CallTemplate, GeneratedWarning, Sequential, WikiTextGenerator


def _partToArgs(part: GamePart | NonGamePart | UnknownPart) -> Mapping[str, str | None]:
    common = {
        "name": part.name,
        "subtitle": part.subtitle,
        "series": str(part.series),
        "series_name": part.series_detail.name,
        "series_page": part.series_detail.page_name.full_title
        if part.series_detail.page_name is not None
        else None,
        "index": str(part.index),
    }
    match part:
        case GamePart():
            return {
                "type": "game",
                "page": part.page.full_title,
                **common,
            }
        case NonGamePart():
            return {"type": "non_game", "page": part.page.full_title, **common}
        case UnknownPart():
            return common


def generate_stream(stream: Stream) -> WikiTextGenerator:
    parts = ((str(index + 1), part) for (index, part) in enumerate(stream.parts))
    return Sequential.of(
        GeneratedWarning(),
        CallTemplate(
            "StreamPage",
            index=str(stream.index),
            date=stream.date,
            vods=Sequential.over(
                stream.vods,
                lambda vod: CallTemplate("StreamVod", type=vod.type, link=vod.link),
            ),
            guests=Sequential.over(
                stream.guests, lambda guest: CallTemplate("StreamGuest", name=guest)
            ),
            part_count=str(len(stream.parts)),
            parts=Sequential.over_tuple(
                parts,
                lambda index, part: CallTemplate(
                    "StreamPart",
                    part=index,
                    stream=str(stream.index),
                    date=stream.date,
                    **_partToArgs(part),
                    vods=Sequential.over(
                        part.vods,
                        lambda vod: CallTemplate(
                            "StreamVod",
                            type=vod.type,
                            link=vod.link,
                            for_part=str(index),
                        ),
                    ),
                ),
            ),
        ),
    )


async def part_from_row(
    row: rows.Row,
    topic_task: StreamTopic | Task[StreamTopic],
    subtitle: str | None,
) -> Part:
    topic = await topic_task if isinstance(topic_task, Task) else topic_task
    for series, series_detail in topic.series.items():
        if row.name in series_detail.spreadsheet_names:
            break
    else:
        series = Series(row.series if row.series is not None else 1)
        series_detail = topic.series.get(series, SeriesDetail())
    # Later replaced with correct for series, best guess for now.
    index = IndexInSeries(row.index if row.index is not None else 1)
    vods = tuple(Vod(type=type, link=link) for (type, link) in row.vods)
    match topic:
        case GameStreamTopic():
            return GamePart(
                name=topic.name,
                subtitle=subtitle,
                page=topic.page_name,
                series=series,
                series_detail=series_detail,
                index=index,
                vods=vods,
            )
        case OtherStreamTopic():
            return NonGamePart(
                name=topic.name,
                subtitle=subtitle,
                page=topic.page_name,
                series=series,
                series_detail=series_detail,
                index=index,
                vods=vods,
            )
        case UnknownStreamTopic():
            return UnknownPart(
                name=topic.name,
                subtitle=subtitle,
                series=series,
                series_detail=series_detail,
                index=index,
                vods=vods,
            )


async def resolve_stream(
    stream_data: StreamDataProvider,
    streamRow: rows.Stream,
    parts: Iterable[tuple[rows.Row, StreamTopic | Task[StreamTopic]]],
) -> Stream:
    data = stream_data.for_stream(streamRow.index)
    resolved_parts = await gather(
        *(
            part_from_row(row, topic, data.subtitles.get(index + 1, None))
            for index, (row, topic) in enumerate(parts)
        )
    )
    return Stream(
        index=StreamIndex(streamRow.index),
        date=streamRow.date,
        parts=tuple(resolved_parts),
        vods=tuple(Vod(type=type, link=link) for (type, link) in streamRow.vods),
        guests=data.guest,
    )


SeriesKey = tuple[str, Series]


def series_key(part: Part) -> SeriesKey:
    match part:
        case GamePart(page=page):
            return (f"game:{page}", part.series)
        case NonGamePart(page=page):
            return (f"nongame:{page}", part.series)
        case UnknownPart(name=name):
            return (f"unknown:{name}", part.series)


def fix_series_indices(streams: Iterable[Stream]) -> Iterable[Stream]:
    series_indices = dict[SeriesKey, int]()

    def next_index(key: SeriesKey):
        current = series_indices.get(key, 0) + 1
        series_indices[key] = current
        return IndexInSeries(current)

    def reindex_part(part: Part, indices: dict[SeriesKey, IndexInSeries]):
        return replace(part, index=indices[series_key(part)])

    for stream in streams:
        keys = {series_key(part) for part in stream.parts}
        indices = {key: next_index(key) for key in keys}
        yield replace(
            stream, parts=tuple(reindex_part(part, indices) for part in stream.parts)
        )


async def update_stream(wiki: WikiApi, stream: Stream) -> Change | None:
    page_name = PageTitle(str(stream.index), namespace="Stream")
    existing = await wiki.get_if_exists(page_name, WIKITEXT)
    change = Change(
        description=f"“{page_name.full_title}” was {'created' if isinstance(existing, NoPage) else 'updated'}.",
    )
    await wiki.update(existing, str(generate_stream(stream)), change=change)
    return change


async def update_streams(
    wiki: WikiApi,
    stream_data_task: Task[StreamDataProvider],
    streams: list[
        tuple[
            rows.Stream,
            tuple[tuple[rows.Row, StreamTopic | Task[StreamTopic]], ...],
        ]
    ],
    *,
    update_only_last_n_streams: int | None,
) -> Change | None:
    if update_only_last_n_streams is None or update_only_last_n_streams > 0:
        stream_data = await stream_data_task
        slice = (
            -update_only_last_n_streams if update_only_last_n_streams is not None else 0
        )
        resolved_streams = list(
            fix_series_indices(
                await gather(
                    *(
                        resolve_stream(stream_data, stream, parts)
                        for stream, parts in streams
                    )
                )
            )
        )
        changes = tuple(
            update_stream(wiki, stream) for stream in resolved_streams[slice:]
        )
        return (
            Change.of(
                await gather(*changes),
                description="Stream changes:",
            )
            if changes
            else None
        )
    else:
        return None
