"""Handles parsing and generating RFC 8959 secrets."""

import urllib.parse
from typing import Self, override

SCHEME = "secret-token:"


SAFE_CHARS = "!$&'()*+,;=:@-._~"


class InvalidSecretError(Exception):
    def __init__(self, *, source_description: str, problem: str):
        super().__init__(
            f"The provided secret ({source_description}) was not a valid "
            f"RFC 8959 secret-token URI: {problem}"
        )


class Secret:
    uri: str
    source_description: str

    def __init__(self, *, uri: str, source_description: str):
        """Prefer Secret.from_uri()."""
        if not uri.startswith(SCHEME):
            raise InvalidSecretError(
                source_description=source_description,
                problem=f"The secret URI must start with {SCHEME}.",
            )
        self.uri = uri
        self.source_description = source_description

    @classmethod
    def from_uri(cls, uri: str, /, *, source_description: str) -> Self:
        """Import an external secret token URI, raising an InvalidSecretError
        if it isn't valid."""
        return cls(uri=uri, source_description=source_description)

    @classmethod
    def from_contents(cls, contents: str, /, *, source_description: str) -> Self:
        """Create a secret token URI from the contents."""
        return cls(
            uri=f"{SCHEME}{
                urllib.parse.quote(
                    contents,
                    safe=SAFE_CHARS,
                    encoding='utf-8',
                    errors='strict',
                )
            }",
            source_description=source_description,
        )

    def contents(self) -> str:
        """Get the contents of the secret token URI. Generally best avoided but
        in some cases a service may not support the scheme and so it must be
        removed at the boundaries."""
        return urllib.parse.unquote(
            self.uri.removeprefix(SCHEME),
            encoding="utf-8",
            errors="strict",
        )

    @override
    def __repr__(self):
        return f'Secret(uri=[REDACTED], source_description="{self.source_description}")'
