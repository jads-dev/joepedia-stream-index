import urllib.parse
from typing import Annotated, Any, Literal, NewType, Self

from annotated_types import Len
from pydantic import BaseModel, Field, RootModel, model_serializer, model_validator
from pydantic.dataclasses import dataclass

PageRevisionId = NewType("PageRevisionId", int)
CsrfToken = NewType("CsrfToken", str)
LoginToken = NewType("LoginToken", str)

WikiContentModel = Literal[
    "wikitext",
    "json",
    "css",
    "text",
    "sanitized-css",
]


@dataclass(frozen=True)
class PageTitle:
    title: str
    namespace: str | None = Field(default=None, kw_only=True)

    def __post_init__(self):
        if len(self.title) < 1:
            raise ValueError("Empty titles are invalid.")
        match self.namespace:
            case None:
                if ":" in self.title:
                    raise ValueError(
                        "Invalid title, “:” not allowed in main namespace."
                    )
            case namespace if ":" in namespace:
                raise ValueError("Invalid namespace, “:” not allowed.")
            case "":
                raise ValueError("Invalid namespace, can't be empty.")
            case _:
                pass

    @staticmethod
    def _split_full_title(full_title: str):
        before, sep, after = full_title.partition(":")
        return {"title": before} if sep == "" else {"title": after, "namespace": before}

    @classmethod
    def from_full_title(cls, full_title: str) -> Self:
        return cls(**cls._split_full_title(full_title))

    @property
    def full_title(self) -> str:
        return (
            f"{self.namespace}:{self.title}"
            if self.namespace is not None
            else self.title
        )

    @property
    def encoded_full_title(self) -> str:
        return urllib.parse.quote(self.full_title.replace(" ", "_"), safe="")

    @model_validator(mode="before")
    @classmethod
    def _validate(cls, data: Any) -> Any:
        if isinstance(data, str):
            return cls._split_full_title(data)
        else:
            return data

    @model_serializer(mode="plain")
    def _serialize(self) -> str:
        return self.full_title


class PageInfo(BaseModel):
    fulltext: PageTitle
    exists: Literal["1", "0"]


class NamedPage[Page](
    RootModel[Annotated[dict[str, Page], Len(min_length=1, max_length=1)]]
):
    @property
    def internal_wiki_name(self) -> str:
        return next(iter(self.root.keys()))

    @property
    def page(self) -> Page:
        return next(iter(self.root.values()))


class AskApiResponseQuery(BaseModel):
    results: list[NamedPage[PageInfo]]


class AskApiPagesResponse(BaseModel):
    query: AskApiResponseQuery
    continue_offset: int | None = Field(default=None, alias="query-continue-offset")


class PropertyPrintouts(BaseModel):
    printouts: dict[str, list[str]]


class AskApiPropertiesResponseQuery(BaseModel):
    results: tuple[NamedPage[PropertyPrintouts]] | tuple[()]


class AskApiPropertiesResponse(BaseModel):
    query: AskApiPropertiesResponseQuery


class QueryResponse[Query](BaseModel):
    query: Query


class CsrfTokenResponse(BaseModel):
    csrftoken: CsrfToken


class LoginTokenResponse(BaseModel):
    logintoken: LoginToken


class TokenResponse[TokenType](BaseModel):
    tokens: TokenType


class LoginResult(BaseModel):
    result: Literal["Success", "Failure"]


class LoginResponse(BaseModel):
    login: LoginResult


class PageRevision(BaseModel):
    id: PageRevisionId
    timestamp: str


class PageResponse(BaseModel):
    key: PageTitle
    title: PageTitle
    latest: PageRevision
    content_model: WikiContentModel


class PageWithSourceResponse(PageResponse):
    source: str


class UploadInfo(BaseModel):
    result: Literal["Success", "Failure"]
    filename: str


class UploadResponse(BaseModel):
    upload: UploadInfo


class MediaWikiError(BaseModel):
    code: str
    info: str


class ErrorResponse(BaseModel):
    error: MediaWikiError


class MoveInfo(BaseModel):
    title: PageTitle
    id: PageRevisionId


class MoveResponse(BaseModel):
    move: MoveInfo | None
