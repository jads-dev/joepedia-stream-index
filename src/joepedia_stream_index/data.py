import itertools
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Annotated, Literal, NewType, Self, TypeVar, override

from pydantic import Field, PlainSerializer, model_validator
from pydantic import dataclasses as pydantic

from .sources.igdb.data import IGDBSlug
from .sources.schedujoe.data import ScheduleName
from .sources.wiki.data import PageTitle
from .spreadsheet.data import SpreadsheetName


@dataclass(kw_only=True, frozen=True)
class Change:
    description: str
    children: tuple[Change, ...] = ()

    @classmethod
    def of(cls, *children: Iterable[Change | None], description: str) -> Self | None:
        resolved = tuple(
            child
            for child in itertools.chain.from_iterable(children)
            if child is not None
        )
        return (
            cls(
                description=description,
                children=resolved,
            )
            if resolved
            else None
        )


def _change_tree(changes: tuple[Change, ...], *, prefix: str = "") -> Iterable[str]:
    last_index = len(changes) - 1
    for index, change in enumerate(changes):
        is_last = index == last_index
        yield f"{prefix}{'└' if is_last else '├'}─{change.description}"
        yield from _change_tree(
            change.children, prefix=f"{prefix}{' ' if is_last else '│ '}"
        )


def change_tree(changes: Iterable[Change | None], *, prefix: str = "") -> Iterable[str]:
    return _change_tree(
        tuple(change for change in changes if change is not None), prefix=prefix
    )


PlayState = Literal[
    "Plans to Play", "Locked In", "Is Playing", "Finished", "Dropped", "Not Played"
]

StreamIndex = NewType("StreamIndex", int)
Series = NewType("Series", int)
IndexInSeries = NewType("IndexInSeries", int)

Value = TypeVar("Value")
SortedSet = Annotated[
    set[Value],
    PlainSerializer(
        lambda values: sorted(values), return_type=list[Value], when_used="json"
    ),
]


@pydantic.dataclass(kw_only=True)
class SeriesDetail:
    name: str | None = None
    """An addition to the name for this series to help people identify it."""
    page_name: PageTitle | None = None
    """A page to point to for this series in particular."""
    spreadsheet_names: SortedSet[SpreadsheetName] = Field(
        default_factory=set, exclude_if=lambda names: not names
    )
    """Names from the spreadsheet that indicate this specific series."""

    def __bool__(self):
        return self.name is not None or self.page_name is not None


@pydantic.dataclass(kw_only=True)
class UnresolvedBaseStreamTopic[Identifier](ABC):
    name: str | None = None
    """A human-readable name for the topic."""
    spreadsheet_names: SortedSet[SpreadsheetName] = Field(
        default_factory=set, exclude_if=lambda names: not names
    )
    """Any names used in the spreadsheet that should be treated as referencing this topic."""
    schedule_names: SortedSet[ScheduleName] = Field(
        default_factory=set, exclude_if=lambda names: not names
    )
    """Any names used on schedujoe that should be treated as referencing this topic."""
    series: dict[Series, SeriesDetail] = Field(
        default_factory=dict, exclude_if=lambda series: not series
    )
    """Any series this topic has."""

    @property
    @abstractmethod
    def identifier(self) -> Identifier:
        pass


@pydantic.dataclass(kw_only=True)
class BaseStreamTopic[Identifier](ABC):
    name: str
    """A human-readable name for the topic."""
    spreadsheet_names: SortedSet[SpreadsheetName] = Field(
        default_factory=set, exclude_if=lambda names: not names
    )
    """Any names used in the spreadsheet that should be treated as referencing this topic."""
    schedule_names: SortedSet[ScheduleName] = Field(
        default_factory=set, exclude_if=lambda names: not names
    )
    """Any names used on schedujoe that should be treated as referencing this topic."""
    series: dict[Series, SeriesDetail] = Field(
        default_factory=dict, exclude_if=lambda series: not series
    )
    """Any series this topic has."""

    @property
    @abstractmethod
    def identifier(self) -> Identifier:
        pass


@pydantic.dataclass(kw_only=True)
class GameStreamTopic(BaseStreamTopic[IGDBSlug]):
    igdb_slug: IGDBSlug
    """The IGDB URL slug for the specific game."""
    year: int | None = None
    """The year the game was published."""
    page_name: PageTitle
    """The wiki page name, unique for the wiki."""

    @property
    @override
    def identifier(self) -> IGDBSlug:
        return self.igdb_slug


@pydantic.dataclass(kw_only=True)
class UnresolvedGameStreamTopic(UnresolvedBaseStreamTopic[IGDBSlug]):
    igdb_slug: IGDBSlug
    """The IGDB URL slug for the specific game."""
    year: int | None = None
    """The year the game was published."""
    page_name: PageTitle | None = None
    """The wiki page name, unique for the wiki."""

    @property
    @override
    def identifier(self) -> IGDBSlug:
        return self.igdb_slug


@pydantic.dataclass(kw_only=True)
class OtherStreamTopic(BaseStreamTopic[PageTitle]):
    page_name: PageTitle
    """The wiki page name, unique for the wiki."""

    @property
    @override
    def identifier(self) -> PageTitle:
        return self.page_name


@pydantic.dataclass(kw_only=True)
class UnknownStreamTopic(BaseStreamTopic[str]):
    @property
    @override
    def identifier(self) -> str:
        return self.name


StreamTopic = GameStreamTopic | OtherStreamTopic | UnknownStreamTopic
UnresolvedStreamTopic = UnresolvedGameStreamTopic
AnyStreamTopic = StreamTopic | UnresolvedGameStreamTopic


class DuplicateFinder[Identity, Value]:
    _seen: dict[Identity, Value]
    _identities: Callable[[Value], set[Identity]]
    _duplicates: list[tuple[Identity, Value, Value]]

    def __init__(self, identities: Callable[[Value], set[Identity]]):
        self._seen = {}
        self._duplicates = []
        self._identities = identities

    def check(self, value: Value):
        identities = self._identities(value)
        duplicated = identities & self._seen.keys()
        if not duplicated:
            self._seen.update((identity, value) for identity in identities)
        else:
            for identity in duplicated:
                self._duplicates.append((identity, value, self._seen[identity]))

    def __iter__(self):
        return iter(self._duplicates)


class ValidatedStreamTopics[
    SpecificGameStreamTopic: GameStreamTopic | UnresolvedGameStreamTopic
](ABC):
    game: list[SpecificGameStreamTopic]
    other: list[OtherStreamTopic]
    unknown: list[UnknownStreamTopic]

    def find_duplicates(self) -> None:
        slug_duplicates = DuplicateFinder[
            IGDBSlug, GameStreamTopic | UnresolvedGameStreamTopic
        ](lambda topic: {topic.igdb_slug})
        page_duplicates = DuplicateFinder[PageTitle, OtherStreamTopic](
            lambda topic: {topic.page_name}
        )
        name_duplicates = DuplicateFinder[str, UnknownStreamTopic](
            lambda topic: {topic.name}
        )
        spreadsheet_name_duplicates = DuplicateFinder[
            SpreadsheetName, StreamTopic | UnresolvedStreamTopic
        ](lambda topic: topic.spreadsheet_names)
        schedule_name_duplicates = DuplicateFinder[
            ScheduleName, StreamTopic | UnresolvedStreamTopic
        ](lambda topic: topic.schedule_names)

        series_name_errors: list[
            tuple[StreamTopic | UnresolvedStreamTopic, set[SpreadsheetName]]
        ] = []
        for topic in itertools.chain(self.game, self.other, self.unknown):
            match topic:
                case GameStreamTopic() | UnresolvedGameStreamTopic():
                    slug_duplicates.check(topic)
                case OtherStreamTopic():
                    page_duplicates.check(topic)
                case UnknownStreamTopic():
                    name_duplicates.check(topic)
            spreadsheet_name_duplicates.check(topic)
            schedule_name_duplicates.check(topic)
            missing_series_names = (
                set(
                    itertools.chain.from_iterable(
                        series.spreadsheet_names for series in topic.series.values()
                    )
                )
                - topic.spreadsheet_names
            )
            if missing_series_names:
                series_name_errors.append((topic, missing_series_names))

        issues = itertools.chain(
            (
                f"Duplicated IGDB slug “{slug}” in both “{duplicate.name}”/“{original.name}”."
                for slug, duplicate, original in slug_duplicates
            ),
            (
                f"Duplicated page name “{page.full_title}” in both “{duplicate.name}”/“{original.name}”."
                for page, duplicate, original in page_duplicates
            ),
            (f"Duplicated name “{name}”." for name, _, _ in name_duplicates),
            (
                f"Duplicated spreadsheet name: “{spreadsheet_name}” for “{duplicate.identifier}” (previously used for “{original.identifier}”)."
                for spreadsheet_name, duplicate, original in spreadsheet_name_duplicates
            ),
            (
                f"Duplicated spreadsheet name: “{schedule_name}” for “{duplicate.identifier}” (previously used for “{original.identifier}”)."
                for schedule_name, duplicate, original in schedule_name_duplicates
            ),
            (
                f"Topic “{topic.identifier}” has “{name}” in series spreadsheet names but not in spreadsheet names."
                for topic, missing_series_names in series_name_errors
                for name in missing_series_names
            ),
        )

        errors = [ValueError(issue) for issue in issues]
        if errors:
            raise ExceptionGroup("Stream topics invalid: ", errors)

    @model_validator(mode="after")
    def validate(self) -> Self:
        self.find_duplicates()
        return self


@pydantic.dataclass(kw_only=True)
class StreamTopics(ValidatedStreamTopics[GameStreamTopic]):
    game: list[GameStreamTopic]
    other: list[OtherStreamTopic]
    unknown: list[UnknownStreamTopic]


@pydantic.dataclass(kw_only=True)
class UnresolvedStreamTopics(
    ValidatedStreamTopics[GameStreamTopic | UnresolvedStreamTopic]
):
    game: list[GameStreamTopic | UnresolvedStreamTopic]
    other: list[OtherStreamTopic]
    unknown: list[UnknownStreamTopic]


@dataclass(kw_only=True)
class Game:
    """A game."""

    name: str
    """The name of the game."""
    year: int | None
    """The release year for the game."""
    slug: IGDBSlug
    """The IGDB slug for the game."""
    box_art: PageTitle | None = None
    """A link to the box art."""
    series: tuple[str, ...]
    """The game series this game is a part of."""
    parent: str | None
    """The parent game if this is DLC."""
    play_state: PlayState | None
    """Joe's playing status for the game."""


@dataclass(frozen=True, kw_only=True)
class BasePart:
    name: str
    """The name of the topic."""
    subtitle: str | None
    """A subtitle specific to this part."""
    series: Series
    """Some meaningful subsection of the overall topic."""
    series_detail: SeriesDetail
    """Display detail for the series."""
    index: IndexInSeries
    """The series index within the series."""
    vods: tuple[Vod, ...]
    """Vods for the part of the stream."""


@dataclass(frozen=True, kw_only=True)
class UnknownPart(BasePart):
    """A part of a stream we can't identify."""


@dataclass(frozen=True, kw_only=True)
class NonGamePart(BasePart):
    """A part of a stream doing something outside of playing a game."""

    page: PageTitle
    """The page for the topic on the wiki."""


@dataclass(frozen=True, kw_only=True)
class GamePart(BasePart):
    """A part of a stream where a game was played."""

    page: PageTitle
    """The page for the game on the wiki."""


Part = GamePart | NonGamePart | UnknownPart


@dataclass(frozen=True, kw_only=True)
class Vod:
    """A link to a video of a stream."""

    type: str
    link: str


@dataclass(frozen=True, kw_only=True)
class Stream:
    """A stream of Joe's."""

    index: StreamIndex
    date: str
    parts: tuple[Part, ...]
    vods: tuple[Vod, ...]
    guests: tuple[str, ...]
