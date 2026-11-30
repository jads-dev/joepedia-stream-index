from asyncio import create_task, gather
from collections.abc import Awaitable, Callable, Iterable

from ..data import Change, Game, GameStreamTopic
from ..sources.igdb.game import GameResolver
from ..sources.schedujoe.source import ScheduleSource
from ..sources.wiki.api import WIKITEXT, NoPage, WikiApi
from ..sources.wiki.colors import ColorsProvider
from ..sources.wiki.data import PageTitle
from ..sources.wiki.topics import StreamTopicsProvider
from ..util import logging
from .wikitext import (
    CallTemplate,
    ExternalLink,
    GeneratedWarning,
    Line,
    PageLink,
    Sequential,
    SetProperties,
    WikiTextGenerator,
)

logger = logging.getLogger()


def generate_game(
    color_for: Callable[[str], str],
    game: Game,
) -> WikiTextGenerator:
    return Sequential.of(
        GeneratedWarning(),
        CallTemplate(
            "GamePage",
            name=game.name,
            box_art=game.box_art.full_title if game.box_art is not None else None,
            series=game.series,
            parent=game.parent,
            igdb_slug=game.slug,
            play_state=game.play_state,
            color=color_for(game.name),
        ),
    )


class PageConflictError(Exception):
    page: PageTitle
    new: str
    existing: list[str]

    def __init__(self, page: PageTitle, new: str, existing: list[str], prop: str):
        self.page = page
        self.new = new
        self.existing = existing
        existing_description = (
            f"for {prop} {', '.join(f'“{slug}”' for slug in existing)}"
            if existing
            else f"as a page that doesn't have {prop}."
        )
        super().__init__(
            f"Conflict: {prop} “{new}” wants to be “{page.full_title}” but that page already exists {existing_description}."
        )


async def move_if_needed_with_conflict_check(
    wiki: WikiApi,
    old_name: PageTitle,
    new_name: PageTitle,
    identity_property: str,
    identity: str,
) -> Change | None:
    if old_name != new_name:
        conflict_page = await wiki.get_properties_for_page(
            old_name,
            identity_property,
        )
        if conflict_page is None:
            change = Change(
                description=f"“{old_name.full_title}” was moved to “{new_name.full_title}”."
            )
            await wiki.move(old_name, new_name, change=change)
            return change
        else:
            existing_identity = conflict_page.get(identity_property, [])
            if identity not in existing_identity:
                raise PageConflictError(
                    new_name, identity, existing_identity, identity_property
                )


async def update_game_page(
    wiki: WikiApi,
    colors: ColorsProvider,
    game: Game,
    topic: GameStreamTopic,
    existing_page_task: Awaitable[PageTitle | None],
) -> Iterable[Change | None]:
    try:
        move_change = None
        existing_page = await existing_page_task
        if existing_page is not None:
            move_change = await move_if_needed_with_conflict_check(
                wiki, existing_page, topic.page_name, "Game IGDB Slug", topic.igdb_slug
            )
        wikitext = generate_game(colors.color_picker, game)
        existing_page = await wiki.get_if_exists(topic.page_name, WIKITEXT)
        action = "created" if isinstance(existing_page, NoPage) else "updated"
        page_change = Change(
            description=f"“{topic.page_name.full_title}” was {action}."
        )
        _ = await wiki.update(existing_page, str(wikitext), change=page_change)
        return (
            move_change,
            page_change,
        )
    except PageConflictError as error:
        logger.error(str(error))
        return ()


async def update_game_box_art(
    wiki: WikiApi,
    topic: GameStreamTopic,
    game: Game,
    url: str | None,
    existing_file_task: Awaitable[PageTitle | None],
) -> Iterable[Change | None]:
    try:
        move_change, upload_change = None, None
        if game.box_art is not None:
            existing_file = await existing_file_task
            if existing_file is not None and existing_file != game.box_art:
                move_change = await move_if_needed_with_conflict_check(
                    wiki, existing_file, game.box_art, "Game IGDB Slug", topic.igdb_slug
                )
            if (
                existing_file is None and url is not None
            ):  # TODO: Allow forcing reupload?
                wikitext = Sequential.of(
                    Line(
                        f"The box art for {PageLink(topic.page_name, game.name)}, (from {ExternalLink(url=url, label='IGDB')})."
                    ),
                    SetProperties(
                        **{
                            "Is Box Art For": topic.page_name.full_title,
                            "Game IGDB Slug": topic.igdb_slug,
                        }
                    ),
                )
                upload_change = Change(
                    description=f"Box art uploaded to “{game.box_art.full_title}”."
                )
                await wiki.upload(
                    source_url=url,
                    filename=game.box_art.title,
                    text=str(wikitext),
                    change=upload_change,
                )
        return (move_change, upload_change)
    except PageConflictError as error:
        logger.error(str(error))
        return ()


async def update_game(
    wiki: WikiApi,
    resolver: GameResolver,
    schedule_source: ScheduleSource,
    colors: ColorsProvider,
    topic: GameStreamTopic | None,
    reasons: set[str],
) -> Change | None:
    if topic is None:
        raise ValueError("Removed topic not implemented.")
    existing_box_art = create_task(
        wiki.find_page_by_property(
            namespace="File",
            **{"Is Box Art For.Game IGDB Slug": topic.igdb_slug},
        )
    )
    existing_page = create_task(
        wiki.find_page_by_property(
            namespace="Game",
            **{"Game IGDB Slug": topic.igdb_slug},
        )
    )
    igdb_game = await resolver.get_by_slug(topic.igdb_slug)
    if igdb_game:
        play_state = schedule_source.get_play_state(topic.igdb_slug) or "Finished"
        game = igdb_game.to_game(play_state)
        box_art_url = igdb_game.cover.link() if igdb_game.cover is not None else None
        return Change.of(
            *await gather(
                update_game_page(wiki, colors, game, topic, existing_page),
                update_game_box_art(wiki, topic, game, box_art_url, existing_box_art),
            ),
            description=" ".join(reasons),
        )
    else:
        logger.warning(
            f"Could not update an existing topic which no longer seems to exist on IGDB: “{topic.igdb_slug}”."
        )
        return None


async def handle_existing(
    wiki: WikiApi,
    resolver: GameResolver,
    schedule_source: ScheduleSource,
    colors: ColorsProvider,
    topic: GameStreamTopic,
    *,
    existing: bool = False,
) -> Change | None:
    if existing or not await wiki.exists(topic.page_name):
        return await update_game(
            wiki,
            resolver,
            schedule_source,
            colors,
            topic,
            {
                "The script was set to update existing games."
                if existing
                else "The page was missing on the wiki."
            },
        )


async def update_games(
    wiki: WikiApi,
    resolver: GameResolver,
    topics: StreamTopicsProvider,
    schedule_source: ScheduleSource,
    colors_task: Awaitable[ColorsProvider],
    *,
    check_for_missing_games: bool = False,
    update_existing_games: bool = False,
) -> Change | None:
    colors = await colors_task
    game_updates = (
        create_task(
            update_game(
                wiki,
                resolver,
                schedule_source,
                colors,
                topics.get_game_topic(slug),
                reasons,
            )
        )
        for slug, reasons in topics.requires_wiki_update.items()
    )
    missing_games = (
        (
            create_task(
                handle_existing(
                    wiki,
                    resolver,
                    schedule_source,
                    colors,
                    game,
                    existing=update_existing_games,
                )
            )
            for game in topics.games
            if game.igdb_slug not in topics.requires_wiki_update
        )
        if check_for_missing_games or update_existing_games
        else ()
    )
    return Change.of(
        await gather(*game_updates, *missing_games),
        description="Game changes:",
    )
