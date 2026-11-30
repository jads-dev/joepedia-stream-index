import asyncio
from collections.abc import Mapping
from dataclasses import dataclass

import httpx

from .secret import Secret


@dataclass(frozen=True, kw_only=True)
class ClientCredentials:
    id: str
    secret: Secret


class OAuth:
    auth_url: str
    _auth_lock: asyncio.Lock
    _client_credentials: ClientCredentials
    _access_token: Secret | None

    def __init__(
        self,
        auth_url: str,
        client_credentials: ClientCredentials,
    ):
        self.auth_url = auth_url
        self._auth_lock = asyncio.Lock()
        self._client_credentials = client_credentials
        self._access_token = None

    async def authenticate(
        self,
        client: httpx.AsyncClient,
    ) -> Secret:
        async with self._auth_lock:
            response = await client.post(
                self.auth_url,
                data={
                    "client_id": self._client_credentials.id,
                    "client_secret": self._client_credentials.secret.contents(),
                    "grant_type": "client_credentials",
                },
            )
            access_token = Secret.from_contents(
                response.raise_for_status().json()["access_token"],
                source_description=f"access token from {self.auth_url}",
            )
            self._access_token = access_token
            return access_token

    async def headers(
        self,
        client: httpx.AsyncClient,
    ) -> Mapping[str, str]:
        access_token = (
            self._access_token
            if self._access_token is not None
            else await self.authenticate(client)
        )
        return {
            "Client-ID": self._client_credentials.id,
            "Authorization": f"Bearer {access_token.contents()}",
        }
