from dataclasses import dataclass

from .data import SpreadsheetName


@dataclass
class Row:
    name: SpreadsheetName
    vods: list[tuple[str, str]]
    index: int | None = None
    series: int | None = None


@dataclass
class Stream:
    index: int
    date: str
    host: str | None
    vods: list[tuple[str, str]]
