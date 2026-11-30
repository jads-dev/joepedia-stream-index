import asyncio
import itertools
import traceback
from asyncio import CancelledError, Future, Task
from collections import defaultdict
from collections.abc import Awaitable, Callable, Hashable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import ClassVar, override

from ..util import logging

logger = logging.getLogger()


class BatcherError(Exception):
    pass


class BatcherClosedError(BatcherError):
    closed_at_stack: Sequence[str]

    def __init__(self, closed_at_stack: Sequence[str]):
        self.closed_at_stack = closed_at_stack
        super().__init__(
            f"The batcher is closed, anything enqueued now will never resolve. The batcher was closed at:\n{self.closed_at_stack}"
        )


class UnrequestedError[TaskConfig](BatcherError):
    def __init__(self, config: TaskConfig):
        super().__init__(f"Response for a config that was not requested: {config!r}")


class RepeatedError[TaskConfig](BatcherError):
    def __init__(self, config: TaskConfig):
        super().__init__(
            f"Response for the same config was received multiple times: {config!r}"
        )


class MissingError[TaskConfig](BatcherError):
    def __init__(self, config: TaskConfig):
        super().__init__(f"No response was received for the config: {config!r}")


class BatchErrors(ExceptionGroup[Exception]):
    _message: ClassVar[str] = "Errors occurred while processing a batch."

    def __new__(cls, excs: Sequence[Exception]):
        return super().__new__(cls, cls._message, excs)

    def __init__(self, excs: Sequence[Exception]):
        super().__init__(self._message, excs)

    @override
    def derive(self, errors: Sequence[Exception]) -> BatchErrors:  # pyright: ignore[reportIncompatibleMethodOverride]
        return BatchErrors(errors)


class Batcher[TaskConfig: Hashable, TaskResult](
    AbstractAsyncContextManager["Batcher[TaskConfig, TaskResult]"]
):
    """Batch requests. It is assumed that processing is idempotent, no
    promise of deduplication is given. Multiple batches may be processed at once."""

    _queue: defaultdict[TaskConfig, Future[TaskResult]]
    _batch_size: int
    _process: Callable[
        [Iterable[TaskConfig]],
        Awaitable[Iterable[tuple[TaskConfig, TaskResult | Exception]]],
    ]
    _error_on_repeated: bool
    _error_on_unrequested: bool
    _background: set[Task[None]]
    _closed_at: tuple[str, ...] | None
    _flush_after: timedelta
    _flush_timer: Task[None] | None

    def _new_queue(
        self, items: Iterable[tuple[TaskConfig, Future[TaskResult]]] | None = None
    ) -> defaultdict[TaskConfig, Future[TaskResult]]:
        def future():
            loop = asyncio.get_running_loop()
            return loop.create_future()

        queue = defaultdict[TaskConfig, Future[TaskResult]](future)
        if items is not None:
            queue.update(items)
        return queue

    def __init__(
        self,
        process_batch: Callable[
            [Iterable[TaskConfig]],
            Awaitable[Iterable[tuple[TaskConfig, TaskResult | Exception]]],
        ],
        *,
        flush_after: timedelta | None = None,
        batch_size: int = 25,
        error_on_repeated: bool = True,
        error_on_unrequested: bool = True,
    ):
        self._queue = self._new_queue()
        if batch_size < 1:
            raise ValueError("Batch size must be at least one.")
        self._batch_size = batch_size
        self._process = process_batch
        self._error_on_repeated = error_on_repeated
        self._error_on_unrequested = error_on_unrequested
        self._background = set()
        self._closed_at = None
        self._flush_after = (
            flush_after if flush_after is not None else timedelta(seconds=0.5)
        )
        if self._flush_after.total_seconds() <= 0:
            raise ValueError("Flush after much be positive.")
        self._flush_timer = None

    async def _run_given_batch(
        self, batch: dict[TaskConfig, Future[TaskResult]]
    ) -> list[Exception]:
        errors: list[Exception] = []
        try:
            results = await self._process(batch.keys())
            for config, result in results:
                future = batch.get(config)
                unrequested = future is None
                repeated = future is not None and future.done()
                if self._error_on_repeated and repeated:
                    errors.append(RepeatedError(config))
                elif self._error_on_unrequested and unrequested:
                    errors.append(UnrequestedError(config))
                elif not unrequested and not repeated:
                    if not isinstance(result, Exception):
                        future.set_result(result)
                    else:
                        future.set_exception(result)
            for config, future in batch.items():
                if not future.done():
                    missing_error = MissingError(config)
                    errors.append(missing_error)
                    future.set_exception(missing_error)
        except Exception as error:  # noqa: BLE001
            errors.append(error)
            for config, future in batch.items():
                if not future.done():
                    future.set_exception(error)
        except CancelledError:
            for future in batch.values():
                if not future.done():
                    _ = future.cancel()
            raise
        return errors

    async def process(self) -> None:
        """Process up to a single batch, including a partial one, if needed."""
        match len(self._queue):
            case 0:
                return
            case size if size < self._batch_size:
                batch = self._queue
                self._queue = self._new_queue()
            case _:
                processing = iter(self._queue.items())
                batch = dict(itertools.islice(processing, 0, self._batch_size))
                self._queue = self._new_queue(processing)
        errors = await self._run_given_batch(batch)
        if errors:
            raise BatchErrors(errors)

    async def process_all(self) -> None:
        """Process all batches, including partial ones."""
        processing = self._queue
        self._queue = self._new_queue()
        results = await asyncio.gather(
            *(
                self._run_given_batch(dict(batch))
                for batch in itertools.batched(processing.items(), self._batch_size)
            )
        )
        errors = list(itertools.chain.from_iterable(results))
        if errors:
            raise BatchErrors(errors)

    async def process_if_needed(self) -> None:
        """Process whole batches until no more are ready."""
        while len(self._queue) >= self._batch_size:
            await self.process()

    async def _flush(self) -> None:
        try:
            await asyncio.sleep(self._flush_after.total_seconds())
            self._background.add(asyncio.create_task(self.process_all()))
        except Exception as error:  # noqa: BLE001
            logger.error(error)

    def _reset_flush_timer(self) -> None:
        if self._flush_timer is not None:
            _ = self._flush_timer.cancel()
        self._flush_timer = asyncio.create_task(self._flush())

    async def _process_if_needed(self) -> None:
        try:
            await self.process_if_needed()
        except BaseException as error:  # noqa: BLE001
            logger.error(error)
        finally:
            if self._queue:
                self._reset_flush_timer()

    def _background_process_if_needed(self) -> None:
        self._background = {task for task in self._background if not task.done()}
        if len(self._queue) >= self._batch_size:
            self._background.add(asyncio.create_task(self._process_if_needed()))
        else:
            self._reset_flush_timer()

    def enqueue(self, config: TaskConfig) -> Awaitable[TaskResult]:
        """Queue the given task config in a batch."""
        if not self._closed_at:
            # logger.debug(f"Enqueued task {len(self._queue)}: {config!r}")
            result = asyncio.shield(self._queue[config])
            self._background_process_if_needed()
            return result
        else:
            raise BatcherClosedError(self._closed_at)

    def enqueue_all(
        self, configs: Iterable[TaskConfig]
    ) -> Awaitable[Iterable[TaskResult]]:
        """Queue the given task configs in batches."""
        if not self._closed_at:
            results = tuple(self._queue[config] for config in configs)
            # logger.debug(f"Enqueued {len(results)} tasks up to {len(self._queue)}.")
            result = asyncio.shield(asyncio.gather(*results))
            self._background_process_if_needed()
            return result
        else:
            raise BatcherClosedError(self._closed_at)

    async def close(self) -> None:
        self._closed_at = tuple(traceback.format_stack())
        if self._flush_timer is not None and not self._flush_timer.done():
            _ = self._flush_timer.cancel()
        _ = await asyncio.gather(*self._background)
        await self.process_all()

    @override
    async def __aexit__(self, *_exc: object) -> None:
        await self.close()
