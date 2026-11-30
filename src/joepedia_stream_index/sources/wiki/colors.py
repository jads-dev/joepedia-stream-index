import hashlib
from collections.abc import Callable, Sequence

from pydantic import TypeAdapter

from .api import Json, WikiApi
from .data import PageTitle


class ColorsProvider:
    colors: Sequence[str]
    """The colors to pick from."""
    color_picker: Callable[[str], str]
    """Get a color using the hash of the string, giving the same color each
    time as long as the length of the color list doesn't change."""

    @staticmethod
    def _stable_hash(key: str) -> int:
        """A hash that should produce the same number for a string each time."""
        hash = hashlib.md5(bytes(key, "UTF-8"), usedforsecurity=False)
        return int.from_bytes(hash.digest(), signed=False)

    def __init__(self, colors: Sequence[str]):
        self.colors = colors

        max = len(self.colors)

        def color_for_name(name: str) -> str:
            return self.colors[self._stable_hash(name) % max]

        self.color_picker = color_for_name


colors_content_type = Json(TypeAdapter(Sequence[str]))


async def colors_provider(wiki: WikiApi):
    page = await wiki.get(PageTitle("Stream Index/colors.json"), colors_content_type)
    return ColorsProvider(page.content)
