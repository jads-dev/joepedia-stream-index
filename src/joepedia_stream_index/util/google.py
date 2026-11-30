from __future__ import annotations

import asyncio
from contextlib import AbstractAsyncContextManager
from typing import Any, cast, override

import httpx
from aiogoogle.models import Request, Response
from aiogoogle.sessions.abc import AbstractSession


class HttpxSession(AbstractSession, AbstractAsyncContextManager["HttpxSession"]):
    _session: httpx.AsyncClient

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._session = httpx.AsyncClient(*args, **kwargs, http2=True)

    @override
    async def __aexit__(
        self,
        *args: object,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        await self._session.aclose()

    @override
    async def send(
        self,
        *requests: Request,
        timeout: float | httpx.Timeout | None = None,
        full_res: bool = False,
        raise_for_status: bool = True,
        session_factory: Any = None,
        auth_manager: Any = None,
        **kwargs: Any,
    ) -> Any:
        async def fire_request(request: Request) -> Response:
            response: httpx.Response = await self._session.request(
                method=request.method or "GET",
                url=cast(str, request.url),
                headers=request.headers,  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                data=request.data,
                json=request.json,  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType]
                timeout=request.timeout or timeout,
            )

            is_json = "json" in response.headers.get("content-type", "")

            result = Response(
                url=str(response.url),
                headers=response.headers,
                status_code=response.status_code,
                json=response.json() if is_json and response.content else None,
                data=None if is_json else response.content,
                reason=response.reason_phrase,
                req=request,
                session_factory=session_factory or self.__class__,
                auth_manager=auth_manager,
                user_creds=kwargs.get("user_creds"),
            )

            if raise_for_status:
                result.raise_for_status()

            return result

        results: list[Response] = await asyncio.gather(
            *(fire_request(request) for request in requests)
        )

        if len(results) == 1:
            [result] = results
            return result if full_res else result.content  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
        else:
            return results if full_res else [r.content for r in results]  # pyright: ignore[reportUnknownMemberType]
