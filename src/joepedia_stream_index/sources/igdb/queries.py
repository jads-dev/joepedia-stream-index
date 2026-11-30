import builtins
import types
import typing
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence, Sized
from dataclasses import KW_ONLY, dataclass, field
from typing import (
    Any,
    ClassVar,
    NewType,
    TypeForm,
    TypeVar,
    cast,
    get_args,
    get_origin,
    overload,
    override,
)

import typing_extensions
from pydantic import BaseModel, RootModel, TypeAdapter


def encodeValue(value: str | int) -> str:
    match value:
        case str():
            return f'"{value.replace("\\", "\\\\").replace('"', '\\"')}"'
        case int():
            return f"{value}"


def encode_where_clause(key: str, value: str | int | Iterable[str | int]) -> str:
    match value:
        case int(number) | str(number):
            return f"{key} = {encodeValue(number)}"
        case values:
            return f"{key} = ({','.join(encodeValue(value) for value in values)})"


type FilterValue = str | int


@dataclass(frozen=True)
class EqualsFilter:
    value: FilterValue

    def encode(self) -> str:
        return f" = {encodeValue(self.value)}"


@dataclass(frozen=True)
class InFilter:
    values: tuple[FilterValue, ...]

    def encode(self) -> str:
        return f"=({', '.join(encodeValue(value) for value in self.values)})"


type Filter = EqualsFilter | InFilter


@dataclass(frozen=True)
class WhereField:
    key: str
    filter: Filter

    def encode(self) -> str:
        return f"{self.key}{self.filter.encode()}"


@dataclass(frozen=True)
class WhereAnd:
    clauses: tuple[WhereClause, ...]

    def encode(self) -> str:
        return f"({' & '.join(clause.encode() for clause in self.clauses)})"


@dataclass(frozen=True)
class WhereOr:
    clauses: tuple[WhereClause, ...]

    def encode(self) -> str:
        return f"({' | '.join(clause.encode() for clause in self.clauses)})"


type WhereClause = WhereAnd | WhereOr | WhereField


def fields_for(
    model: TypeForm[Any] | typing_extensions.TypeForm[Any] | NewType | None,
    *,
    prefix: tuple[str, ...] = (),
) -> Iterable[str]:
    origin = get_origin(model)
    if origin is None:
        match model:
            case builtins.str | builtins.int:
                yield ".".join(prefix)
            case cls if isinstance(cls, type) and issubclass(cls, RootModel):
                yield from fields_for(
                    cls.model_fields["root"].annotation, prefix=prefix
                )
            case cls if isinstance(cls, type) and issubclass(cls, BaseModel):
                for name, info in cls.model_fields.items():
                    full_name = (*prefix, name)
                    yield from fields_for(info.annotation, prefix=full_name)
            case cls if isinstance(cls, NewType):
                yield from fields_for(cls.__supertype__, prefix=prefix)
            case _:
                raise ValueError(
                    f"Unknown type (“{model!r}”) for query at “{'.'.join(prefix)}”."
                )
    else:
        match (origin, get_args(model)):
            case (
                types.UnionType | typing.Union,  # pyright: ignore[reportDeprecated]
                [value, types.NoneType] | [types.NoneType, value],
            ):
                yield from fields_for(value, prefix=prefix)
            case (cls, [value]) if issubclass(cls, Sequence):
                yield from fields_for(value, prefix=prefix)
            case _:
                raise ValueError(
                    f"Unknown type (“{origin!r}”) for query at “{'.'.join(prefix)}”."
                )


@dataclass(frozen=True)
class Query[Result: BaseModel]:
    endpoint: str
    result: type[Result]
    _: KW_ONLY
    fields: Sequence[str] = field(init=False)
    where: WhereClause | None = None
    search: str | None = None
    offset: int | None = None
    limit: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "fields", tuple(fields_for(self.result)))
        match self.limit:
            case int(low) if low < 1:
                raise ValueError("Limit must be at least one.")
            case int(high) if high > 500:
                raise ValueError("IGDB has a maximum page size of 500.")
            case _:
                pass
        if self.offset is not None and self.offset < 0:
            raise ValueError("Negative offsets aren't allowed.")

    def encode(self) -> Iterable[str]:
        fields_clause = f"fields {', '.join(self.fields)};"
        where_clause = f"where {self.where.encode()};" if self.where else None
        search_clause = (
            f"search {encodeValue(self.search)};" if self.search is not None else None
        )
        offset_clause = f"offset {self.offset};" if self.offset is not None else None
        limit_clause = f"limit {self.limit};" if self.limit is not None else None
        return (
            clause
            for clause in (
                fields_clause,
                where_clause,
                search_clause,
                offset_clause,
                limit_clause,
            )
            if clause is not None
        )

    def encode_for_batch(self, name: str) -> str:
        clauses = "\n".join(f"    {clause}" for clause in self.encode())
        return f'query {self.endpoint} "{name}" {{\n{clauses}\n}};'

    def parse_response(self, response: str) -> Result:
        return self.result.model_validate_json(response)


QueryResult = TypeVar("QueryResult", bound=BaseModel)
NamedQuery = tuple[str, Query[QueryResult]]


class BatchResponse(BaseModel):
    name: str
    result: Any


class Batch[Queries: Sized, Results, Result: BaseModel](ABC):
    MAX_BATCH_SIZE: ClassVar[int] = 10

    queries: Queries

    def __post_init__(self) -> None:
        match len(self.queries):
            case length if length < 1:
                raise ValueError("Empty batches are not allowed.")
            case length if length > self.MAX_BATCH_SIZE:
                raise ValueError(
                    f"Batches can't be larger than {self.MAX_BATCH_SIZE} queries."
                )
            case _:
                pass

    @abstractmethod
    def encode(self) -> str:
        pass

    @abstractmethod
    def parse_response(self, response: str) -> Results:
        pass

    @abstractmethod
    def unbatch(self) -> Iterable[Query[Result]]:
        pass


MISSING = sentinel("MISSING")


def index_key(index: int) -> str:
    return f"q{index}"


@dataclass(frozen=True)
class IndexedBatch[
    Result: BaseModel,
    Results: tuple[BaseModel | MISSING, ...] = tuple[Result | MISSING, ...],
](Batch[tuple[Query[Result], ...], Results, Result]):
    queries: tuple[Query[Result], ...]

    @override
    def encode(self) -> str:
        return "\n".join(
            query.encode_for_batch(index_key(index))
            for index, query in enumerate(self.queries)
        )

    @override
    def parse_response(self, response: str) -> Results:
        results_by_name = {
            query_response.name: query_response.result
            for query_response in TypeAdapter(list[BatchResponse]).validate_json(
                response
            )
        }
        results_with_queries = (
            (results_by_name.get(index_key(index), MISSING), query)
            for index, query in enumerate(self.queries)
        )
        return cast(
            Results,
            tuple(
                query.result.model_validate(result)
                if result is not MISSING
                else MISSING
                for (result, query) in results_with_queries
            ),
        )

    @override
    def unbatch(self) -> Iterable[Query[Result]]:
        return self.queries


@overload
def batch[A: BaseModel, B: BaseModel](
    queries: tuple[Query[A], Query[B]],
) -> IndexedBatch[A | B, tuple[A | MISSING, B | MISSING]]: ...
@overload
def batch[A: BaseModel, B: BaseModel, C: BaseModel](
    queries: tuple[Query[A], Query[B], Query[C]],
) -> IndexedBatch[A | B | C, tuple[A | MISSING, B | MISSING, C | MISSING]]: ...
@overload
def batch[A: BaseModel, B: BaseModel, C: BaseModel, D: BaseModel](
    queries: tuple[Query[A], Query[B], Query[C], Query[D]],
) -> IndexedBatch[
    A | B | C | D, tuple[A | MISSING, B | MISSING, C | MISSING, D | MISSING]
]: ...
@overload
def batch[A: BaseModel, B: BaseModel, C: BaseModel, D: BaseModel, E: BaseModel](
    queries: tuple[Query[A], Query[B], Query[C], Query[D], Query[E]],
) -> IndexedBatch[
    A | B | C | D | E,
    tuple[A | MISSING, B | MISSING, C | MISSING, D | MISSING, E | MISSING],
]: ...
@overload
def batch[
    A: BaseModel,
    B: BaseModel,
    C: BaseModel,
    D: BaseModel,
    E: BaseModel,
    F: BaseModel,
](
    queries: tuple[Query[A], Query[B], Query[C], Query[D], Query[E], Query[F]],
) -> IndexedBatch[
    A | B | C | D | E | F,
    tuple[A | MISSING, B | MISSING, C | MISSING, D | MISSING, E | MISSING, F | MISSING],
]: ...
@overload
def batch[
    A: BaseModel,
    B: BaseModel,
    C: BaseModel,
    D: BaseModel,
    E: BaseModel,
    F: BaseModel,
    G: BaseModel,
](
    queries: tuple[
        Query[A], Query[B], Query[C], Query[D], Query[E], Query[F], Query[G]
    ],
) -> IndexedBatch[
    A | B | C | D | E | F | G,
    tuple[
        A | MISSING,
        B | MISSING,
        C | MISSING,
        D | MISSING,
        E | MISSING,
        F | MISSING,
        G | MISSING,
    ],
]: ...
@overload
def batch[
    A: BaseModel,
    B: BaseModel,
    C: BaseModel,
    D: BaseModel,
    E: BaseModel,
    F: BaseModel,
    G: BaseModel,
    H: BaseModel,
](
    queries: tuple[
        Query[A], Query[B], Query[C], Query[D], Query[E], Query[F], Query[G], Query[H]
    ],
) -> IndexedBatch[
    A | B | C | D | E | F | G | H,
    tuple[
        A | MISSING,
        B | MISSING,
        C | MISSING,
        D | MISSING,
        E | MISSING,
        F | MISSING,
        G | MISSING,
        H | MISSING,
    ],
]: ...
@overload
def batch[
    A: BaseModel,
    B: BaseModel,
    C: BaseModel,
    D: BaseModel,
    E: BaseModel,
    F: BaseModel,
    G: BaseModel,
    H: BaseModel,
    I: BaseModel,
](
    queries: tuple[
        Query[A],
        Query[B],
        Query[C],
        Query[D],
        Query[E],
        Query[F],
        Query[G],
        Query[H],
        Query[I],
    ],
) -> IndexedBatch[
    A | B | C | D | E | F | G | H | I,
    tuple[
        A | MISSING,
        B | MISSING,
        C | MISSING,
        D | MISSING,
        E | MISSING,
        F | MISSING,
        G | MISSING,
        H | MISSING,
        I | MISSING,
    ],
]: ...
@overload
def batch[
    A: BaseModel,
    B: BaseModel,
    C: BaseModel,
    D: BaseModel,
    E: BaseModel,
    F: BaseModel,
    G: BaseModel,
    H: BaseModel,
    I: BaseModel,
    J: BaseModel,
](
    queries: tuple[
        Query[A],
        Query[B],
        Query[C],
        Query[D],
        Query[E],
        Query[F],
        Query[G],
        Query[H],
        Query[I],
        Query[J],
    ],
) -> IndexedBatch[
    A | B | C | D | E | F | G | H | I | J,
    tuple[
        A | MISSING,
        B | MISSING,
        C | MISSING,
        D | MISSING,
        E | MISSING,
        F | MISSING,
        G | MISSING,
        H | MISSING,
        I | MISSING,
        J | MISSING,
    ],
]: ...
@overload
def batch[Result: BaseModel](
    queries: tuple[Query[Result], ...],
) -> IndexedBatch[Result]: ...
def batch(queries: tuple[Query[Any], ...]) -> IndexedBatch[Any, Any]:
    return IndexedBatch(queries)


@dataclass(frozen=True)
class NamedBatch[Result: BaseModel](
    Batch[dict[str, Query[Result]], dict[str, Result], Result]
):
    queries: dict[str, Query[Result]]

    @override
    def encode(self) -> str:
        return "\n".join(
            query.encode_for_batch(name) for name, query in self.queries.items()
        )

    @override
    def parse_response(self, response: str) -> dict[str, Result]:
        results_by_name = {
            query_response.name: query_response.result
            for query_response in TypeAdapter(list[BatchResponse]).validate_json(
                response
            )
        }
        results = (
            (name, query, results_by_name.get(name, MISSING))
            for name, query in self.queries.items()
        )
        return {
            name: query.result.model_validate(result)
            for name, query, result in results
            if result is not MISSING
        }

    @override
    def unbatch(self) -> Iterable[Query[Result]]:
        return self.queries.values()
