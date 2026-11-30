from collections.abc import Iterator
from typing import cast


def iter_leaves[Error: Exception](group: ExceptionGroup[Error]) -> Iterator[Error]:
    for exc in group.exceptions:
        if isinstance(exc, ExceptionGroup):
            yield from iter_leaves(cast(ExceptionGroup[Error], exc))
        else:
            yield exc
