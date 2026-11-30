from contextlib import AbstractAsyncContextManager
from typing import override

from aiogoogle import Aiogoogle
from aiogoogle.auth.creds import ApiKey

from ...util.google import HttpxSession
from ...util.secret import Secret


class GoogleApiError(Exception):
    def __init__(self):
        super().__init__("There was an error accessing Google's API.")


class GoogleApi(AbstractAsyncContextManager["GoogleApi"]):
    _api: Aiogoogle

    def __init__(self, api_key: Secret):
        self._api = Aiogoogle(
            session_factory=HttpxSession, api_key=ApiKey(api_key.contents())
        )

    @override
    async def __aenter__(self):
        _ = await self._api.__aenter__()
        return self

    @override
    async def __aexit__(self, *_exc: object):
        await self.close()

    async def close(self):
        await self._api.__aexit__()

    async def export(self, file_id: str, mime_type: str) -> bytes:
        drive = await self._api.discover("drive", "v3")
        data = await self._api.as_api_key(  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
            drive.files.export(fileId=file_id, mimeType=mime_type)  # pyright: ignore[reportCallIssue]
        )
        if data is not None:
            return data  # pyright: ignore[reportUnknownVariableType]
        else:
            raise GoogleApiError()
