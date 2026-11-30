import itertools
from asyncio import gather
from collections.abc import Awaitable, Callable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Any, ClassVar, override

from pydantic import BaseModel, RootModel

from ...data import Game, GameStreamTopic, PlayState
from ...util import logging
from ...util.batcher import Batcher
from ..wiki.data import PageTitle
from .api import IGDBApi
from .data import IGDBSlug, SteamId
from .queries import (
    MISSING,
    EqualsFilter,
    IndexedBatch,
    InFilter,
    Query,
    WhereAnd,
    WhereField,
    WhereOr,
)

logger = logging.getLogger()


class IGDBNamed(BaseModel):
    name: str


class IGDBImage(BaseModel):
    image_id: str

    def link(self, size: str = "t_cover_big"):
        return f"https://images.igdb.com/igdb/image/upload/{size}/{self.image_id}.jpg"


class IGDBGameType(BaseModel):
    type: str


class IGDBGame(BaseModel):
    slug: IGDBSlug
    name: str
    parent_game: IGDBNamed | None = None
    collections: list[IGDBNamed] | None = None
    cover: IGDBImage | None = None
    first_release_date: int | None = None
    game_type: IGDBGameType

    @property
    def parent_game_name(self):
        return self.parent_game.name if self.parent_game else None

    @property
    def collection_names(self) -> Iterable[str]:
        return (
            (collection.name for collection in self.collections)
            if self.collections
            else ()
        )

    @property
    def year(self):
        return (
            datetime.fromtimestamp(
                self.first_release_date,
                tz=UTC,
            ).year
            if self.first_release_date
            else None
        )

    def to_game(self, play_state: PlayState | None) -> Game:
        collections = (
            tuple(collection.name for collection in self.collections)
            if self.collections
            else ()
        )
        parent = (
            self.parent_game.name
            if self.parent_game
            and self.parent_game.name
            and self.game_type.type == "DLC"
            else None
        )
        return Game(
            name=self.name,
            year=self.year,
            slug=self.slug,
            box_art=PageTitle(
                f"{self.name.replace(':', '')} ({self.year}) Box Art.jpg",
                namespace="File",
            )
            if self.cover is not None
            else None,
            series=collections,
            parent=parent,
            play_state=play_state,
        )

    def to_topic(self) -> GameStreamTopic:
        return GameStreamTopic(
            igdb_slug=self.slug,
            name=self.name,
            year=self.year,
            page_name=PageTitle(self.name, namespace="Game"),
        )


class IGDBGameWithAlternativeNames(IGDBGame):
    alternative_names: list[IGDBNamed] | None = None

    @property
    def names(self) -> Iterable[str]:
        yield self.name
        if self.alternative_names:
            for alt in self.alternative_names:
                yield alt.name


class IGDBBundle(BaseModel):
    slug: IGDBSlug


class IGDBGameWithBundles(IGDBGame):
    bundles: list[IGDBBundle] | None = None

    @property
    def bundle_slugs(self) -> Iterable[IGDBSlug]:
        if self.bundles:
            for bundle in self.bundles:
                yield bundle.slug


class Many[Result](RootModel[list[Result]]):
    @property
    def singular(self):
        match self.root:
            case []:
                return None
            case [value]:
                return value
            case _:
                raise ValueError("More than one result requested as singular.")


class SteamIdAndGame(BaseModel):
    uid: str
    game: IGDBGame

    @property
    def steam_id(self) -> SteamId:
        return SteamId(int(self.uid))


class GameResolver(AbstractAsyncContextManager["GameResolver"]):
    QUERY_BATCH_SIZE: ClassVar[int] = 10
    FILTER_BATCH_SIZE: ClassVar[int] = 100

    _api: IGDBApi
    _query_batcher: Batcher[Query[Any], Any]
    _slug_batcher: Batcher[IGDBSlug, IGDBGame | None]
    _steam_id_batcher: Batcher[SteamId, IGDBGame | None]
    _name_batcher: Batcher[str, IGDBGameWithAlternativeNames | None]
    _bundle_batcher: Batcher[IGDBSlug, Sequence[IGDBGameWithBundles]]

    _cache: dict[IGDBSlug, IGDBGame]

    def __init__(self, igdb_api: IGDBApi):
        async def run_query_batch(
            queries: Iterable[Query[Any]],
        ) -> Iterable[tuple[Query[Any], Any | None]]:
            batch = tuple(queries)
            match len(batch):
                case 0:
                    return ()
                case 1:
                    (query,) = batch
                    return ((query, await igdb_api.request(query)),)
                case _:
                    results = await igdb_api.batchRequest(IndexedBatch(batch))
                    return zip(batch, results)

        self._query_batcher = Batcher(run_query_batch, batch_size=self.QUERY_BATCH_SIZE)
        self._slug_batcher = Batcher(
            lambda slugs: self.get_by_slugs(tuple(slugs)),
            batch_size=self.FILTER_BATCH_SIZE,
        )
        self._steam_id_batcher = Batcher(
            lambda steam_ids: self.get_by_steam_ids(tuple(steam_ids)),
            batch_size=self.FILTER_BATCH_SIZE,
        )
        self._name_batcher = Batcher(
            lambda names: self.get_by_names(tuple(names)),
            batch_size=self.FILTER_BATCH_SIZE,
        )
        self._bundle_batcher = Batcher(
            lambda bundles: self.get_by_bundles(bundles),
            batch_size=self.FILTER_BATCH_SIZE,
        )
        self._api = igdb_api
        self._cache = {}

    def _add_to_cache(self, *values: IGDBGame):
        for value in values:
            self._cache[value.slug] = value

    async def _from_cache_or(
        self,
        slug: IGDBSlug,
        on_cache_miss: Callable[[IGDBSlug], Awaitable[IGDBGame | None]],
    ):
        cached = self._cache.get(slug)
        return cached if cached is not None else await on_cache_miss(slug)

    def _enqueue_query[Result: BaseModel, Missing](
        self, query: Query[Result], *, missing: Callable[[], Missing]
    ) -> Awaitable[Result | Missing]:
        result = self._query_batcher.enqueue(query)

        async def inner():
            value = await result
            return value if value is not MISSING else missing()

        return inner()

    def search(self, query: str) -> Awaitable[IGDBGame | None]:
        async def get():
            quick = await self.get_by_name(query)
            if quick is not None:
                return quick
            else:
                # IGDB (undocumented) drops searches in batches, so we do them
                # one by one. Hence the fast path above.
                response = await self._api.request(
                    Query("games", Many[IGDBGame], limit=1, search=query)
                )
                game = response.singular
                if game is not None:
                    self._add_to_cache(game)
                return game

        return get()

    def get_by_bundles(
        self, bundles: Iterable[IGDBSlug]
    ) -> Awaitable[Iterable[tuple[IGDBSlug, Sequence[IGDBGameWithBundles]]]]:
        bundle_set = set(bundles)

        async def get():
            result = await self._enqueue_query(
                Query(
                    "games",
                    Many[IGDBGameWithBundles],
                    limit=self.FILTER_BATCH_SIZE,
                    where=WhereField("bundles.slug", InFilter(tuple(bundle_set))),
                ),
                missing=lambda: Many[IGDBGameWithBundles]([]),
            )

            games = result.root
            self._add_to_cache(*games)
            results: dict[IGDBSlug, list[IGDBGameWithBundles]] = {
                bundle: [] for bundle in bundle_set
            }
            for result in games:
                for bundle in result.bundle_slugs:
                    if bundle in bundle_set:
                        results[bundle].append(result)
            return results.items()

        return get()

    def get_by_bundle(
        self, bundle: IGDBSlug
    ) -> Awaitable[Sequence[IGDBGameWithBundles]]:
        return self._bundle_batcher.enqueue(bundle)

    def get_by_names(
        self, names: tuple[str, ...]
    ) -> Awaitable[Iterable[tuple[str, IGDBGameWithAlternativeNames | None]]]:
        name_set = set(names)

        async def get():
            result = await self._enqueue_query(
                Query(
                    "games",
                    Many[IGDBGameWithAlternativeNames],
                    limit=self.FILTER_BATCH_SIZE,
                    where=WhereOr(
                        (
                            WhereField("name", InFilter(tuple(name_set))),
                            WhereField(
                                "alternative_names.name", InFilter(tuple(name_set))
                            ),
                        )
                    ),
                ),
                missing=lambda: Many[IGDBGameWithAlternativeNames]([]),
            )

            def first_of(
                game: IGDBGameWithAlternativeNames,
            ) -> Iterable[tuple[str, IGDBGameWithAlternativeNames]]:
                for name in game.names:
                    if name in name_set:
                        yield (name, game)
                        return

            games = result.root
            self._add_to_cache(*games)
            results: dict[str, IGDBGameWithAlternativeNames | None] = {
                name: None for name in names
            }
            results.update(
                itertools.chain.from_iterable(first_of(game) for game in games)
            )
            return results.items()

        return get()

    def get_by_name(self, name: str) -> Awaitable[IGDBGameWithAlternativeNames | None]:
        return self._name_batcher.enqueue(name)

    def get_by_slugs(
        self,
        slugs: tuple[IGDBSlug, ...],
    ) -> Awaitable[Iterable[tuple[IGDBSlug, IGDBGame | None]]]:
        async def get():
            result = await self._enqueue_query(
                Query(
                    "games",
                    Many[IGDBGame],
                    limit=self.FILTER_BATCH_SIZE,
                    where=WhereField("slug", InFilter(slugs)),
                ),
                missing=lambda: Many[IGDBGame]([]),
            )
            games = result.root
            self._add_to_cache(*games)
            results: dict[IGDBSlug, IGDBGame | None] = {slug: None for slug in slugs}
            results.update((game.slug, game) for game in games)
            return results.items()

        return get()

    def get_by_slug(self, slug: IGDBSlug) -> Awaitable[IGDBGame | None]:
        return self._from_cache_or(slug, self._slug_batcher.enqueue)

    def get_by_steam_ids(
        self, steam_ids: tuple[SteamId, ...]
    ) -> Awaitable[Iterable[tuple[SteamId, IGDBGame | None]]]:
        async def get():
            result = await self._enqueue_query(
                Query(
                    "external_games",
                    Many[SteamIdAndGame],
                    limit=self.FILTER_BATCH_SIZE,
                    where=WhereAnd(
                        (
                            WhereField(
                                "uid", InFilter(tuple(str(id) for id in steam_ids))
                            ),
                            WhereField("external_game_source", EqualsFilter(1)),
                        )
                    ),
                ),
                missing=lambda: Many[SteamIdAndGame]([]),
            )
            steam_ids_and_games = result.root
            self._add_to_cache(*(result.game for result in steam_ids_and_games))
            results: dict[SteamId, IGDBGame | None] = {
                steam_id: None for steam_id in steam_ids
            }
            results.update(
                (steam_ids_and_game.steam_id, steam_ids_and_game.game)
                for steam_ids_and_game in steam_ids_and_games
            )
            return results.items()

        return get()

    def get_by_steam_id(self, steam_id: SteamId) -> Awaitable[IGDBGame | None]:
        return self._steam_id_batcher.enqueue(steam_id)

    @override
    async def __aenter__(self):
        _ = await gather(
            self._slug_batcher.__aenter__(),
            self._steam_id_batcher.__aenter__(),
            self._query_batcher.__aenter__(),
        )
        return self

    @override
    async def __aexit__(self, *_exc: object) -> None:
        _ = await gather(
            self._slug_batcher.close(),
            self._steam_id_batcher.close(),
            self._query_batcher.close(),
        )
