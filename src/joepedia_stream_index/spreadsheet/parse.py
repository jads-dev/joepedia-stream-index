import csv
import itertools
from collections.abc import Iterable, Mapping, MutableMapping, Sequence
from datetime import datetime
from typing import TextIO

from ..util import logging
from .data import SpreadsheetName
from .rows import Row, Stream

logger = logging.getLogger()


class SpreadsheetParseError(Exception):
    def __init__(self, message: str):
        super().__init__(message)


# Add a protocol to a link if it is missing.
def ensure_link_protocol(link: str) -> str:
    return link if link.startswith("https://") else f"https://{link}"


# Apply replacements to a string to ensure it uses canonical names.
def canonicalise(replacements: Mapping[str, str], value: str) -> str:
    for target, replacement in replacements.items():
        value = value.replace(target, replacement)
    return value


# Get an int from a string.
def numerical(value: str) -> int:
    try:
        return int(value, 10)
    except ValueError:
        stripped = value.strip("?! ~").replace(",", "")
        if stripped != value:
            return numerical(stripped)
        else:
            raise


# Get a date in a standard format.
def canonicalise_date(date: str | None) -> str | None:
    if date:
        return datetime.strptime(date, "%a, %m/%d/%Y").strftime("%Y-%m-%d")
    else:
        return None


class SkipRow(SpreadsheetParseError):
    """A row was recognised as skippable."""

    stream: Stream | None

    def __init__(
        self,
        message: str,
        row: list[str],
        parsed_row: Row | None = None,
        *,
        stream: Stream | None = None,
    ):
        self.stream = stream
        row_repr = parsed_row if parsed_row is not None else row
        stream_part = f"\n  Stream: {stream!r}" if stream is not None else ""
        super().__init__(f"Row skipped: {message}{stream_part}\n  Row: {row_repr!r}")


class RowParseError(SpreadsheetParseError):
    """An error while parsing a row."""

    def __init__(self, message: str, row: list[str]):
        super().__init__(f"Error parsing row: {message}\n  Row: {row!r}")


def stream_changed(
    row: list[str],
    stream: Stream | None,
    index: str | None,
    date: str | None,
    host: str | None,
    vods: list[tuple[str, str]],
) -> Stream | None:
    index_number = numerical(index) if index else None
    canonical_date = canonicalise_date(date)
    maybe_host = host if host else None
    if stream is not None and index_number is None and canonical_date is None:
        return None
    elif index_number is None:
        raise SkipRow("no stream index, assuming it is a video.", row)
    elif canonical_date is None:
        raise SpreadsheetParseError("stream index but no date, something is wrong")
    else:
        return Stream(
            index=index_number, date=canonical_date, host=maybe_host, vods=vods
        )


def parse_row(
    context_stream: Stream | None,
    row: list[str],
) -> tuple[Stream | None, Row]:
    try:
        [
            raw_index,
            raw_date,
            game_name,
            raw_game_index,
            vod_with_chat,
            vod_abridged,
            vod_without_chat,
            _with_chat_channel,
            _without_chat_channel,
            _notes,
            raw_host,
        ] = row

        vods = [
            (key, ensure_link_protocol(value))
            for (key, value) in [
                ("with_chat", vod_with_chat),
                ("without_chat", vod_without_chat),
                ("abridged", vod_abridged),
            ]
            if value
        ]

        new_stream = stream_changed(
            row, context_stream, raw_index, raw_date, raw_host, vods
        )
        stream = new_stream if new_stream is not None else context_stream

        parsed_row = Row(
            name=SpreadsheetName(game_name),
            index=numerical(raw_game_index) if raw_game_index else None,
            vods=vods,
        )

        if stream is not None:
            if stream.index < 300 and game_name == "Signalis":
                raise SkipRow("joke Signalis entry", row, parsed_row, stream=stream)

            if stream.host is not None:
                raise SkipRow("non-Joe stream", row, parsed_row, stream=stream)

            if parsed_row.name == "Umineko When They Cry":
                if parsed_row.index is not None and parsed_row.index > 21:
                    parsed_row.index -= 21
                    parsed_row.name = SpreadsheetName(
                        "Umineko When They Cry - Answer Arcs"
                    )
                else:
                    parsed_row.name = SpreadsheetName(
                        "Umineko When They Cry - Question Arcs"
                    )

        if parsed_row.name == "":
            raise ValueError("Empty name in row.")

        return (new_stream, parsed_row)

    except SkipRow:
        raise
    except Exception as error:
        raise RowParseError(str(error), row) from error


def parse(
    file: TextIO,
    *,
    skip_rows: int = 0,
) -> Iterable[tuple[Stream, Sequence[Row]]]:
    reader = csv.reader(file, delimiter=",", quotechar='"', doublequote=True)

    game_series: MutableMapping[str, int] = {}
    series_progress: MutableMapping[tuple[str, int], tuple[int, int]] = {}
    context: Stream | None = None
    parts: list[Row] = []
    highest_stream = 0
    for row in itertools.islice(reader, skip_rows, None):
        try:
            (new_stream, parsed_row) = parse_row(context, row)
            if context and new_stream:
                expected = context.index + 1
                actual = new_stream.index
                if actual != expected:
                    raise SkipRow(
                        f"expected stream {expected}, got {actual}",
                        row,
                        parsed_row=parsed_row,
                        stream=new_stream,
                    )
            series = game_series.get(parsed_row.name, 0)
            series_index = parsed_row.index if parsed_row.index is not None else 1
            (expected_series_index, last_progressed_stream) = series_progress.get(
                (parsed_row.name, series), (1, None)
            )
            expected_series_index += 1
            # Not split stream.
            if not (
                last_progressed_stream == highest_stream
                and expected_series_index - 1 == series_index
            ):
                # Start of new series.
                if series_index == 1:
                    series += 1
                    game_series[parsed_row.name] = series
                elif expected_series_index != series_index:
                    logger.warning(
                        f"Warning: expected game stream {expected_series_index}, got {series_index}.\n Row: {parsed_row!r}",
                    )
            parsed_row.series = series
            if new_stream:
                if context and parts:
                    yield context, parts
                parts = [parsed_row]
                context = new_stream
            else:
                parts.append(parsed_row)
            highest_stream = max(context.index if context else -1, highest_stream)
            series_progress[(parsed_row.name, series)] = (series_index, highest_stream)
        except SkipRow as skipped:
            logger.warning(str(skipped))
        except Exception as error:  # noqa: BLE001
            context = None
            logger.error(error)
    if context and parts:
        yield context, parts
    logger.info(f"Parsed spreadsheet, found up to stream {highest_stream}.")
