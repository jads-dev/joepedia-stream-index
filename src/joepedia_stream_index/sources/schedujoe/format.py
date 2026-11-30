from typing import Any

from pydantic import BaseModel, Field

from ..igdb.data import SteamId
from ..schedujoe.data import ScheduleName


class Divider(BaseModel):
    divider: bool


class Game(BaseModel):
    title: str | None = None
    icon: str | None = None
    reason: str | None = None
    rating: str | None = None
    id: str | None = None
    sid: SteamId | None = None
    note: str | None = None
    img: str | None = None
    logo: str | None = None
    thin: bool = False
    ignore_logo: bool = False
    yt: str | None = None
    pt: str | None = None
    unofficial_vod: bool = False
    hidden: bool = False
    nest: list[str] = Field(default_factory=list)
    link: str | None = None


Category = dict[ScheduleName, Divider | Game]


class Schedule(BaseModel):
    schedule: Any = Field(exclude=True)

    past_games: Category
    current: Category
    dated: Category
    future: Category
    lock_it_in: Category
    unordered: Category
