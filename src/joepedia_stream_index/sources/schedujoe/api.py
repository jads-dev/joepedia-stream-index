from contextlib import AbstractAsyncContextManager
from typing import override

import httpx
import yaml

from .format import Schedule


class SchedujoeApi(AbstractAsyncContextManager["SchedujoeApi"]):
    _client: httpx.AsyncClient
    url: str

    def __init__(
        self,
        *,
        url: str = "https://raw.githubusercontent.com/JokelaR/schedujoe/refs/heads/main/generator_data.yaml",
    ):
        self._client = httpx.AsyncClient(timeout=30, http2=True, follow_redirects=True)
        self.url = url

    @override
    async def __aenter__(self):
        _ = await self._client.__aenter__()
        return self

    @override
    async def __aexit__(self, *_exc: object):
        await self.close()

    async def close(self):
        await self._client.aclose()

    async def get_schedule(self) -> Schedule:
        response = await self._client.get(url=self.url)
        raw = yaml.safe_load(response.text)
        return Schedule.model_validate(raw)
