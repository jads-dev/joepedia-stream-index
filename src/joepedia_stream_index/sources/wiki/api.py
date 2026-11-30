import asyncio
from abc import ABC, abstractmethod
from collections.abc import AsyncIterable, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import timedelta
from http import HTTPStatus
from typing import Any, ClassVar, TypeVar, cast, final, override

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError
from throttled.asyncio import RateLimiterType, Throttled

from ...data import Change
from ...util import logging
from ...util.secret import Secret
from .data import (
    AskApiPagesResponse,
    AskApiPropertiesResponse,
    CsrfToken,
    CsrfTokenResponse,
    ErrorResponse,
    LoginResponse,
    LoginTokenResponse,
    MoveResponse,
    PageResponse,
    PageTitle,
    PageWithSourceResponse,
    QueryResponse,
    TokenResponse,
    UploadResponse,
    WikiContentModel,
)

logger = logging.getLogger()


class WikiError(Exception):
    def __init__(self, message: str):
        super().__init__(message)


class WikiApiError(WikiError):
    response: Any
    url: httpx.URL
    method: str
    status_code: int

    def __init__(self, response: httpx.Response):
        self.url = response.request.url
        self.method = response.request.method
        self.response = response.content
        self.status_code = response.status_code
        super().__init__(
            f"There was an error using the response from the wiki ({self.status_code}). The full response from {self.url}:\n{self.response}"
        )


class WikiAuthError(WikiError):
    def __init__(self, reason: str, response: Any | None = None):
        suffix = f"The full response: {response!r}" if response is not None else ""
        super().__init__(
            f"There was an error authenticating with the wiki. {reason}{suffix}"
        )


@dataclass(frozen=True, kw_only=True)
class BotCredentials:
    name: str
    user: str
    password: Secret


@dataclass(frozen=True, kw_only=True)
class Page[ContentType]:
    title: PageTitle
    revision_id: int
    content_type: ContentTypeCodec[ContentType]
    content: ContentType


@dataclass(frozen=True, kw_only=True)
class NoPage[ContentType]:
    title: PageTitle
    content_type: ContentTypeCodec[ContentType]


class ContentTypeCodec[ContentType](ABC):
    content_type: ClassVar[WikiContentModel]
    """The content type to expect from/declare to the wiki."""

    @abstractmethod
    def decode(self, content: str) -> ContentType:
        """Decode the content from the wiki."""

    @abstractmethod
    def encode(self, content: ContentType) -> str:
        """Encode the content for the wiki."""


@final
class WikiText(ContentTypeCodec[str]):
    content_type = "wikitext"

    @override
    def decode(self, content: str) -> str:
        return content

    @override
    def encode(self, content: str) -> str:
        return content


Model = TypeVar("Model")


@final
class Json[Model](ContentTypeCodec[Model]):
    content_type = "json"

    _model: TypeAdapter[Model]

    def __init__(self, model: TypeAdapter[Model]):
        self._model = model

    @override
    def decode(self, content: str) -> Model:
        return self._model.validate_json(content)

    @override
    def encode(self, content: Model) -> str:
        return self._model.dump_json(content, indent=2, exclude_none=True).decode()


WIKITEXT = WikiText()


@dataclass(frozen=True)
class Backoff:
    base: timedelta = field(default_factory=lambda: timedelta(seconds=1))
    rate: float = 2
    max: timedelta = field(default_factory=lambda: timedelta(seconds=60))

    def __post_init__(self):
        if self.rate < 1:
            raise ValueError("Backoff rate must be at least 1.")
        if self.base > self.max:
            raise ValueError(
                f"Base backoff duration ({self.base}) must be less than max backoff duration ({self.max})"
            )


@dataclass(frozen=True)
class RetryConfig(AsyncIterable[int]):
    attempts: int = 5
    backoff: Backoff = field(default_factory=Backoff)

    def __post_init__(self):
        if self.attempts < 1:
            raise ValueError("Must try at least once.")

    @override
    async def __aiter__(self):
        current = self.backoff.base.total_seconds()
        max = self.backoff.max.total_seconds()
        for attempt in range(self.attempts):
            yield attempt
            await asyncio.sleep(current)
            current = min(current * 2, max)


class WikiApi(AbstractAsyncContextManager["WikiApi"]):
    api_base_url: str
    rest_base_url: str
    retry_config: RetryConfig
    _auth_lock: asyncio.Lock
    _client: httpx.AsyncClient
    _credentials: BotCredentials
    _authenticated: bool
    _rate_limit: Throttled
    _dry_run: bool
    _comment: str
    _csrf_lock: asyncio.Lock
    _csrf_token: CsrfToken | None

    def __init__(
        self,
        bot_credentials: BotCredentials,
        *,
        rate_limit: int = 10,
        comment: str,
        url: str = "https://wiki.jads.stream",
        api_base_url: str = "/api.php",
        rest_base_url: str = "/rest.php/v1/",
        dry_run: bool = False,
        retry_config: RetryConfig | None = None,
    ):
        if rate_limit > 50:
            raise ValueError(
                "The wiki does not allow more than fifty requests per second."
            )
        url = url.removesuffix("/")
        self.api_base_url = f"{url}{api_base_url}"
        self.rest_base_url = f"{url}{rest_base_url}"
        self.retry_config = retry_config or RetryConfig()
        self._comment = comment
        self._authenticated = False
        self._auth_lock = asyncio.Lock()
        self._credentials = bot_credentials
        self._client = httpx.AsyncClient(timeout=30, http2=True, follow_redirects=True)
        self._rate_limit = Throttled(
            key="wiki",
            using=RateLimiterType.SLIDING_WINDOW.value,
            quota=f"{rate_limit}/s",
            timeout=60 * 10,
        )
        self._dry_run = dry_run
        self._csrf_lock = asyncio.Lock()
        self._csrf_token = None

    def _build_comment(
        self, *, comment: str | None = None, change: Change | None = None
    ) -> str:
        comment = comment if comment is not None else self._comment
        return f"{comment} {change.description}" if change is not None else comment

    def preload(self) -> Awaitable[None]:
        async def preload_internal() -> None:
            await self.authenticate()
            _ = await self._get_csrf_token()

        return asyncio.create_task(preload_internal())

    @override
    async def __aenter__(self):
        _ = await self._client.__aenter__()
        return self

    @override
    async def __aexit__(self, *_exc: object):
        await self.close()

    async def close(self):
        await self._client.aclose()

    async def authenticate(self, *, force: bool = False) -> None:
        async with self._auth_lock, self._rate_limit:
            if force or not self._authenticated:
                self._csrf_token = None
                raw_response = await self._client.get(
                    url=self.api_base_url,
                    params={
                        "action": "query",
                        "meta": "tokens",
                        "type": "login",
                        "format": "json",
                    },
                )
                response = QueryResponse[
                    TokenResponse[LoginTokenResponse]
                ].model_validate_json(raw_response.raise_for_status().text)
                token = response.query.tokens.logintoken
                raw_response = await self._client.post(
                    url=self.api_base_url,
                    data={
                        "action": "login",
                        "lgname": f"{self._credentials.user}@{self._credentials.name}",
                        "lgpassword": self._credentials.password.contents(),
                        "lgtoken": token,
                        "format": "json",
                    },
                )
                response = LoginResponse.model_validate_json(
                    raw_response.raise_for_status().text
                )
                if response.login.result == "Success":
                    self._authenticated = True
                else:
                    raise WikiAuthError(
                        "The wiki rejected the log-in request.", raw_response.text
                    )

    async def _request_handle[Result](
        self,
        handle: Callable[[httpx.Response], Result],
        *,
        path: str | None = None,
        base_url: str | None = None,
        method: str = "GET",
        body: Mapping[str, Any] | None = None,
        data: Mapping[str, Any] | None = None,
        csrf_token: bool = False,
        retry_config: RetryConfig | None = None,
        **params: str | float | bool | None | Sequence[str | float | bool | None],
    ) -> Result:
        failure = ValueError("Must make at least one attempt.")
        async for _attempt in retry_config or self.retry_config:
            if not self._authenticated:
                await self.authenticate()
            async with self._rate_limit:
                base = base_url or self.rest_base_url
                url = f"{base}{path}" if path else base
                if csrf_token:
                    if body is not None:
                        body = {**body, "token": await self._get_csrf_token()}
                    elif data is not None:
                        data = {**data, "token": await self._get_csrf_token()}
                response = await self._client.request(
                    method=method,
                    url=url,
                    params=params,
                    json=body,
                    data=data,
                )
            if 200 <= response.status_code < 300:
                try:
                    return handle(response)
                except (ValidationError, WikiApiError) as error:
                    try:
                        response = ErrorResponse.model_validate_json(response.text)
                        match response.error.code:
                            case "badtoken":
                                self._csrf_token = None
                                failure = WikiAuthError(
                                    "Could not get a working CSRF token."
                                )
                                continue
                            case _:
                                raise
                    except:  # noqa: E722
                        raise error
            elif response.status_code == HTTPStatus.UNAUTHORIZED:
                self._authenticated = False
                failure = WikiAuthError(
                    "Logged in but still got unauthorized responses."
                )
            elif response.status_code == HTTPStatus.FORBIDDEN:
                self._csrf_token = None
                failure = WikiAuthError("Could not get a working CSRF token.")
            elif 500 <= response.status_code < 600:
                failure = WikiApiError(response)
            else:
                raise WikiApiError(response)
        raise failure

    async def _request[Result: BaseModel](
        self,
        model: type[Result],
        /,
        *,
        path: str | None = None,
        base_url: str | None = None,
        method: str = "GET",
        body: Mapping[str, Any] | None = None,
        data: Mapping[str, Any] | None = None,
        csrf_token: bool = False,
        retry_config: RetryConfig | None = None,
        **params: str | float | bool | None | Sequence[str | float | bool | None],
    ) -> Result:
        return await self._request_handle(
            lambda response: model.model_validate_json(response.text),
            path=path,
            base_url=base_url,
            method=method,
            body=body,
            data=data,
            csrf_token=csrf_token,
            retry_config=retry_config,
            **params,
        )

    async def _get_csrf_token(self, *, force: bool = False) -> CsrfToken:
        if force or self._csrf_token is None:
            async with self._csrf_lock:
                response = await self._request(
                    QueryResponse[TokenResponse[CsrfTokenResponse]],
                    base_url=self.api_base_url,
                    action="query",
                    meta="tokens",
                    type="csrf",
                    format="json",
                )
                self._csrf_token = response.query.tokens.csrftoken
        return self._csrf_token

    async def get[ContentType](
        self, title: PageTitle, content_type: ContentTypeCodec[ContentType]
    ) -> Page[ContentType]:
        response = await self._request(
            PageWithSourceResponse, path=f"page/{title.encoded_full_title}"
        )
        if response.content_model != content_type.content_type:
            raise WikiError(
                f"“{title.full_title}” is not a “{content_type.content_type}” page."
            )
        return Page(
            title=title,
            revision_id=response.latest.id,
            content=content_type.decode(response.source),
            content_type=content_type,
        )

    async def get_if_exists[ContentType](
        self, title: PageTitle, content_type: ContentTypeCodec[ContentType]
    ) -> Page[ContentType] | NoPage[ContentType]:
        try:
            return await self.get(title, content_type)
        except WikiApiError as error:
            if error.status_code == 404:
                return NoPage(title=title, content_type=content_type)
            else:
                raise

    async def exists(self, title: PageTitle) -> bool:
        try:
            _ = await self._request(
                PageResponse, path=f"page/{title.encoded_full_title}/bare"
            )
            return True
        except WikiApiError as error:
            if error.status_code == 404:
                return False
            raise

    async def update[ContentType](
        self,
        page: Page[ContentType] | NoPage[ContentType],
        new_content: ContentType,
        *,
        comment: str | None = None,
        change: Change | None = None,
    ) -> None:
        content_type_codec = page.content_type
        if not self._dry_run:
            encoded = content_type_codec.encode(new_content)
            if isinstance(page, Page):
                if page.content == encoded:
                    logger.info(
                        f"Page “{page.title.full_title}” unchanged, skipping update."
                    )
                    return
                latest = {
                    "latest": {
                        "id": page.revision_id,
                    }
                }
            else:
                latest = {}
            full_comment = self._build_comment(comment=comment, change=change)
            _ = await self._request(
                PageWithSourceResponse,
                method="PUT",
                path=f"page/{page.title.encoded_full_title}",
                csrf_token=True,
                body={
                    "source": encoded,
                    "comment": full_comment,
                    **latest,
                    "content_model": content_type_codec.content_type,
                },
            )
            logger.info(f"Page “{page.title.full_title}” updated.")
        else:
            print(f"Dry run, not updating “{page.title.full_title}”:")
            print(content_type_codec.encode(new_content))

    async def create[ContentType](
        self,
        title: PageTitle,
        content_type: ContentTypeCodec[ContentType],
        content: ContentType,
        *,
        comment: str | None = None,
        change: Change | None = None,
    ) -> None:
        if not self._dry_run:
            full_comment = self._build_comment(comment=comment, change=change)
            _ = await self._request(
                PageWithSourceResponse,
                method="POST",
                path="page",
                csrf_token=True,
                body={
                    "title": title,
                    "source": content_type.encode(content),
                    "comment": full_comment,
                    "content_model": content_type.content_type,
                },
            )
            logger.info(f"Page “{title.full_title}” created.")
        else:
            print(f"Dry run, not setting “{title}”:")
            print(content_type.encode(content))

    async def find_pages_by_property(
        self,
        *,
        namespace: str | None = None,
        **properties: str,
    ) -> AsyncIterable[PageTitle]:
        conditions = "|".join(
            (
                *((f":{namespace}:+",) if namespace is not None else ()),
                *(f"{name}::{value}" for (name, value) in properties.items()),
            )
        )

        continue_offset: int | None = 0

        while continue_offset is not None:
            response = await self._request(
                AskApiPagesResponse,
                base_url=self.api_base_url,
                action="askargs",
                format="json",
                utf8="true",
                formatversion="2",
                api_version="3",
                conditions=conditions,
                parameters=f"continue={continue_offset}" if continue_offset else None,
            )
            for result in response.query.results:
                if result.page.exists:
                    yield result.page.fulltext

            continue_offset = response.continue_offset

    async def find_page_by_property(
        self,
        *,
        namespace: str | None = None,
        **properties: str,
    ) -> PageTitle | None:
        found = None
        async for page in self.find_pages_by_property(
            namespace=namespace, **properties
        ):
            if found is not None:
                raise WikiError("Multiple matching pages found.")
            found = page
        return found

    async def get_properties_for_page[Properties: str](
        self,
        page: PageTitle,
        *properties: Properties,
    ) -> dict[Properties, list[str]] | None:
        response = await self._request(
            AskApiPropertiesResponse,
            base_url=self.api_base_url,
            action="askargs",
            format="json",
            utf8="true",
            formatversion="2",
            api_version="3",
            conditions=page.full_title,
            printouts="|".join(properties),
            parameters="mainlabel=-",
        )
        if response.query.results:
            [result_page] = response.query.results
            return cast(dict[Properties, list[str]], result_page.page.printouts)
        else:
            return None

    async def move(
        self,
        old_title: PageTitle,
        new_title: PageTitle,
        /,
        reason: str | None = None,
        change: Change | None = None,
    ) -> None:
        if not self._dry_run:
            full_reason = self._build_comment(comment=reason, change=change)

            def handle_repsonse(response: httpx.Response):
                if MoveResponse.model_validate_json(response.text).move is None:
                    raise WikiApiError(response)
                logger.info(
                    f"Page “{old_title.full_title}” moved to “{new_title.full_title}”."
                )

            return await self._request_handle(
                handle_repsonse,
                method="POST",
                csrf_token=True,
                base_url=self.api_base_url,
                data={
                    "action": "move",
                    "title": old_title,
                    "newtitle": new_title,
                    "reason": full_reason,
                },
            )
        else:
            print(
                f"Dry run, not moving “{old_title.full_title}” to “{new_title.full_title}”."
            )

    async def upload(
        self,
        *,
        source_url: str,
        filename: str,
        text: str,
        comment: str | None = None,
        change: Change | None = None,
    ) -> None:
        page_name = PageTitle(filename, namespace="File")
        if not self._dry_run:
            full_comment = self._build_comment(comment=comment, change=change)

            def handle_repsonse(response: httpx.Response):
                match TypeAdapter(UploadResponse | ErrorResponse).validate_json(
                    response.text
                ):
                    case UploadResponse(upload=upload):
                        if upload.result == "Success":
                            logger.info(
                                f"File “{source_url}” uploaded as “{page_name.full_title}”."
                            )
                        else:
                            raise WikiApiError(response)
                    case ErrorResponse(error=error):
                        if error.code == "fileexists-no-change":
                            logger.info(
                                f"File “{source_url}” was already uploaded as “{page_name.full_title}”, unchanged."
                            )
                        else:
                            raise WikiApiError(response)

            return await self._request_handle(
                handle_repsonse,
                method="POST",
                base_url=self.api_base_url,
                csrf_token=True,
                data={
                    "action": "upload",
                    "filename": filename,
                    "url": source_url,
                    "text": text,
                    "format": "json",
                    "ignorewarnings": "1",
                    "comment": full_comment,
                },
            )

        else:
            print(f"Dry run, not uploading “{page_name.full_title}”:")
            print(text)
