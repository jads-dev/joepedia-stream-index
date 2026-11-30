import logging as baselogging
import sys
from asyncio import create_task, gather, run
from dataclasses import KW_ONLY, dataclass, field
from typing import Annotated, ClassVar

from cyclopts import App, Group, Parameter, Token, default_name_transform, validators
from cyclopts.validators import MutuallyExclusive

from . import metadata
from .process import process
from .sources.google.api import GoogleApi
from .sources.igdb.api import IGDBApi
from .sources.schedujoe.api import SchedujoeApi
from .sources.wiki.api import BotCredentials, WikiApi
from .util import logging
from .util.oauth import ClientCredentials
from .util.secret import Secret


def str_converter(_env_value_name: str, env_file_name: str, token: Token) -> str:
    match token.source:
        case "env" if token.keyword == env_file_name:
            filename = token.value
            with open(filename, "r") as file:
                return file.read()
        case _:
            return token.value


def secret_converter(
    env_value_name: str, env_file_name: str, token: Token
) -> tuple[str, str]:
    match token.source:
        case "cli":
            return (token.value, f"the {token.keyword} argument")
        case "env" if token.keyword == env_value_name:
            return (
                token.value,
                f"from the “{env_value_name}” environment variable",
            )
        case "env" if token.keyword == env_file_name:
            filename = token.value
            with open(filename, "r") as file:
                return (
                    file.read(),
                    f"from “{filename}” from the “{env_file_name}” environment variable",
                )
        case _:
            raise ValueError(
                f"Unexpected token source/keyword: “{token.source}”/“{token.keyword}”."
            )


def FromEnv(env_var: str) -> Parameter:
    env_names = (env_var, f"{env_var}_FILE")

    def convert(cls: type, tokens: tuple[Token]):
        (token,) = tokens
        if issubclass(cls, Secret):
            (value, description) = secret_converter(*env_names, token)
            return cls.from_uri(value, source_description=description)
        else:
            return str_converter(*env_names, token)

    return Parameter(
        n_tokens=1,
        accepts_keys=False,
        converter=convert,
        env_var=env_names,
    )


FROM_NAME = sentinel("FROM_NAME")


class ConfigBase:
    config_group: ClassVar[Group]


def ConfigGroup(*, name: str | None = None, prefix: str | None | FROM_NAME = FROM_NAME):
    def transformer(prefix: str | None):
        def transform(name: str):
            return f"{prefix}-{default_name_transform(name)}"

        return transform if prefix is not None else None

    def parameterise[Self: ConfigBase](cls: type[Self]) -> type[Self]:
        resolved_name = name if name is not None else cls.__name__
        resolved_prefix = prefix if prefix is not FROM_NAME else resolved_name.lower()
        cls.config_group = Group(resolved_name)
        return Parameter(
            name="*",
            name_transform=transformer(resolved_prefix),
            group=cls.config_group,
        )(cls)

    return parameterise


@ConfigGroup(prefix=None)
@dataclass
class Spreadsheet(ConfigBase):
    _: KW_ONLY

    google_api_key: Annotated[Secret, FromEnv("GOOGLE_API_KEY")]
    """ The API key for google drive API access, as a RFC 8959 secret-token URI."""
    id: Annotated[
        str, FromEnv("SPREADSHEET_ID"), Parameter(name="spreadsheet", metavar="ID")
    ] = "1ITQm2xYrVj7sycFsjwPSe8bbCFu3OJmPSGtzm3ZImRE"
    """Specify the ID of the google spreadsheet to source the stream data
    from. The default is Falco's."""
    header_skip: Annotated[
        int, Parameter(validator=validators.Number(gte=0), metavar="ROWS")
    ] = 52
    """The number of rows to skip from the spreadsheet, to ignore headers."""


@ConfigGroup()
@dataclass
class Wiki(ConfigBase):
    _: KW_ONLY

    bot_name: Annotated[
        str,
        FromEnv("MEDIAWIKI_BOT_NAME"),
        Parameter(metavar="NAME"),
    ] = f"{metadata.name}-bot"
    """ The name of the bot for accessing and updating mediawiki."""
    user: Annotated[str, FromEnv("MEDIAWIKI_BOT_USER"), Parameter(metavar="USERNAME")]
    """ The user providing the bot password for accessing and updating
    mediawiki."""
    password: Annotated[
        Secret,
        FromEnv("MEDIAWIKI_BOT_PASSWORD"),
    ]
    """The bot password for accessing and updating mediawiki, as a RFC 8959
    secret-token URI."""
    rate_limit: Annotated[int, Parameter(validator=validators.Number(gt=0, lte=50))] = (
        10
    )
    """A limit on the number of requests per second to make to the wiki, a
    maximum of 50 is allowed by the wiki."""
    url: Annotated[str, Parameter(metavar="URL")] = "https://wiki.jads.stream"
    """The URL for the wiki."""


@ConfigGroup()
@dataclass
class IGDB(ConfigBase):
    _: KW_ONLY

    id: Annotated[str, FromEnv("IGDB_ID"), Parameter(metavar="ID")]
    """The client ID for IGDB's API."""
    secret: Annotated[
        Secret,
        FromEnv("IGDB_SECRET"),
    ]
    """The secret for IGDB's API, as a RFC 8959 secret-token URI."""
    rate_limit: Annotated[int, Parameter(validator=validators.Number(gt=0, lte=4))] = 2
    """A limit on the number of requests per second to make to IGDB, a maximum
    of 4 is allowed by IGDB."""


@ConfigGroup()
@dataclass
class Schedujoe(ConfigBase):
    _: KW_ONLY
    url: Annotated[str, Parameter(metavar="URL")] = (
        "https://raw.githubusercontent.com/JokelaR/schedujoe/refs/heads/main/generator_data.yaml"
    )
    """The URL for the schedule YAML."""


update_wiki = App(result_action="call_if_callable")
default_group = update_wiki.group_parameters
verbosity_group = Group(validator=MutuallyExclusive(), show=False)


@update_wiki.default
@dataclass
class UpdateWiki:
    """Collect data from various sources to update the wiki's stream index."""

    _: KW_ONLY

    dry_run: Annotated[bool, Parameter(short_alias=True, negative="")] = False
    """Show the changes that would have been made without actually making
    them."""

    verbosity: Annotated[
        int | None,
        Parameter(
            name=("--verbose", "-v"), count=True, group=(default_group, verbosity_group)
        ),
    ] = None
    """Give more verbose output while processing (repeat for more verbosity)."""

    quiet: Annotated[
        bool,
        Parameter(
            short_alias=True, negative="", group=(default_group, verbosity_group)
        ),
    ] = False
    """Don't show warnings while processing."""

    update_most_recent: Annotated[
        int | None, Parameter(validator=validators.Number(gte=0), metavar="STREAMS")
    ] = None
    """Update only the most recent STREAMS streams, if not given every stream
    will be updated. Setting 0 will mean no streams are updated. All streams will
    be processed regardless to find topics."""

    create_missing_games: Annotated[
        bool,
        Parameter(negative="ignore-missing-games"),
    ] = False
    """Check for missing game pages, otherwise it is assumed that known game
    topics will have game pages already."""

    update_existing_games: Annotated[
        bool,
        Parameter(
            negative="ignore-existing-games",
        ),
    ] = False
    """Creates or updates game pages for known game topics."""

    reason: Annotated[str, FromEnv("UPDATE_REASON"), Parameter(metavar="REASON")] = (
        "was manually run"
    )
    """The reason the script was run, when describing changes to the wiki."""

    spreadsheet: Spreadsheet
    wiki: Wiki
    igdb: IGDB
    schedule: Schedujoe = field(default_factory=Schedujoe)

    async def load(self) -> None:
        logger = logging.getLogger()
        match -1 if self.quiet else self.verbosity or 0:
            case verbosity if verbosity < 0:
                logger.setLevel(baselogging.ERROR)
            case 0:
                logger.setLevel(baselogging.WARNING)
            case 1:
                logger.setLevel(baselogging.INFO)
            case _:
                logger.setLevel(baselogging.DEBUG)
        logger.addHandler(baselogging.StreamHandler(stream=sys.stderr))

        async with (
            WikiApi(
                BotCredentials(
                    name=self.wiki.bot_name,
                    user=self.wiki.user,
                    password=self.wiki.password,
                ),
                rate_limit=self.wiki.rate_limit,
                comment=f"{metadata.name} {self.reason}",
                dry_run=self.dry_run,
            ) as wiki,
            IGDBApi(
                ClientCredentials(id=self.igdb.id, secret=self.igdb.secret),
                rate_limit=self.igdb.rate_limit,
            ) as igdb,
            GoogleApi(self.spreadsheet.google_api_key) as google,
            SchedujoeApi(url=self.schedule.url) as schedujoe,
        ):
            preload_tasks = (igdb.preload(), wiki.preload())
            spreadsheet_task = create_task(
                google.export(self.spreadsheet.id, "text/csv")
            )
            await process(
                wiki,
                igdb,
                schedujoe,
                spreadsheet_task,
                update_only_last_n_streams=self.update_most_recent,
                check_for_missing_games=self.create_missing_games,
                update_existing_games=self.update_existing_games,
            )
            _ = await gather(*preload_tasks)

    def __call__(self) -> None:
        return run(self.load())


if __name__ == "main":
    update_wiki()
