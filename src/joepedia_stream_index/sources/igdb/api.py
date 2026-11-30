import asyncio
from collections.abc import Awaitable, Sized
from contextlib import AbstractAsyncContextManager
from typing import override

import httpx
from pydantic import BaseModel
from throttled.asyncio import RateLimiterType, Throttled

from ...util import logging
from ...util.oauth import ClientCredentials, OAuth
from .errors import IGDBApiError
from .queries import Batch, Query

logger = logging.getLogger()


class IGDBApi(AbstractAsyncContextManager["IGDBApi"]):
    api_url_base: str
    _oauth: OAuth
    _client: httpx.AsyncClient
    _rate_limit: Throttled

    def __init__(
        self,
        client_credentials: ClientCredentials,
        *,
        rate_limit: int = 2,
        auth_url: str = "https://id.twitch.tv/oauth2/token",
        base_url: str = "https://api.igdb.com/v4/",
    ):
        if rate_limit > 4:
            raise ValueError("IGDB does not allow more than four requests per second.")
        self.api_url_base = base_url
        self._client = httpx.AsyncClient(timeout=30, http2=True, follow_redirects=True)
        self._oauth = OAuth(auth_url, client_credentials)
        self._rate_limit = Throttled(
            key="igdb",
            using=RateLimiterType.SLIDING_WINDOW.value,
            quota=f"{rate_limit}/s",
            timeout=60 * 10,
        )

    def preload(self) -> Awaitable[None]:
        async def preauth() -> None:
            _ = await self._oauth.authenticate(self._client)

        return asyncio.create_task(preauth())

    @override
    async def __aenter__(self):
        _ = await self._client.__aenter__()
        return self

    @override
    async def __aexit__(self, *_exc: object):
        await self.close()

    async def close(self):
        await self._client.aclose()

    async def _request(self, endpoint: str, query: str) -> str:
        async with self._rate_limit:
            url = f"{self.api_url_base}{endpoint}"
            headers = await self._oauth.headers(self._client)
            response = await self._client.post(
                url=url,
                headers=headers,
                content=query,
            )
            if 200 <= response.status_code < 300:
                return response.text
            else:
                raise IGDBApiError(response.status_code, query, response.text)

    async def request[Response: BaseModel](self, query: Query[Response]) -> Response:
        return query.parse_response(
            await self._request(query.endpoint, "\n".join(query.encode()))
        )

    async def batchRequest[Queries: Sized, Results, Result: BaseModel](
        self, batch: Batch[Queries, Results, Result]
    ) -> Results:
        return batch.parse_response(await self._request("multiquery", batch.encode()))
