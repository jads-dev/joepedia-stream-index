from collections.abc import Mapping
from dataclasses import field

from pydantic import TypeAdapter
from pydantic import dataclasses as pydantic

from .api import Json, WikiApi
from .data import PageTitle


@pydantic.dataclass(frozen=True, kw_only=True)
class AdditionalStreamData:
    guest: tuple[str, ...] = field(default_factory=tuple)
    subtitles: dict[int, str] = field(default_factory=dict)


DEFAULT_ADDITIONAL_STREAM_DATA = AdditionalStreamData()


class StreamDataProvider:
    _stream_data: Mapping[int, AdditionalStreamData]

    def __init__(self, stream_data: Mapping[int, AdditionalStreamData]):
        self._stream_data = stream_data

    def for_stream(self, stream: int) -> AdditionalStreamData:
        return self._stream_data.get(stream, DEFAULT_ADDITIONAL_STREAM_DATA)


stream_data_content_type = Json(TypeAdapter(Mapping[int, AdditionalStreamData]))


async def stream_data_provider(wiki: WikiApi):
    page = await wiki.get(
        PageTitle("Stream Index/streams.json"), stream_data_content_type
    )
    return StreamDataProvider(page.content)
