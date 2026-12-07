"""Focused checks for the Actives filename and CSV validation rules."""

import gzip
import io

from dags.file_validation import (
    EXPECTED_COLUMNS,
    first_validation_failure,
    load_sequence_high_watermarks,
)


VALID_FILENAME = "EU_1_Actives_1_20260101000000.csv"


def make_csv_bytes(header: list[str], row: list[str] | None = None) -> bytes:
    lines = [";".join(header)]
    if row is not None:
        lines.append(";".join(row))
    return ("\n".join(lines) + "\n").encode("utf-8")


def validate(object_key: str, contents: bytes) -> str | None:
    stream = io.BytesIO(contents)
    return first_validation_failure(object_key, len(contents), stream)


def test_valid_csv_passes():
    row = ["value"] * len(EXPECTED_COLUMNS)
    contents = make_csv_bytes(list(EXPECTED_COLUMNS), row)

    assert validate(VALID_FILENAME, contents) is None


def test_gzip_csv_passes():
    row = ["value"] * len(EXPECTED_COLUMNS)
    contents = gzip.compress(make_csv_bytes(list(EXPECTED_COLUMNS), row))

    assert validate(VALID_FILENAME + ".gz", contents) is None


def test_filename_is_checked_before_file_contents():
    assert validate("bad-name.csv", b"") == "pattern_mismatch"


def test_empty_file_is_rejected():
    assert validate(VALID_FILENAME, b"") == "zero_size"


def test_header_without_data_is_rejected():
    contents = make_csv_bytes(list(EXPECTED_COLUMNS))

    assert validate(VALID_FILENAME, contents) == "header_only"


def test_wrong_header_is_rejected():
    header = ["wrong"] * len(EXPECTED_COLUMNS)
    row = ["value"] * len(EXPECTED_COLUMNS)
    contents = make_csv_bytes(header, row)

    assert validate(VALID_FILENAME, contents) == "invalid_column_count"


def test_wrong_data_row_width_is_rejected():
    contents = make_csv_bytes(list(EXPECTED_COLUMNS), ["value"])

    assert validate(VALID_FILENAME, contents) == "invalid_column_count"


def test_invalid_utf8_is_rejected():
    assert validate(VALID_FILENAME, b"\xff\xfe\xff") == "not_text_format"


def test_sequence_high_watermark_includes_rejected_files():
    objects = [
        {"Key": "mediation/validated/EU_1_Actives_3_20260101000000.csv"},
        {
            "Key": "mediation/rejected/duplicate/"
            "EU_1_Actives_8_20260102000000.csv."
            + "a" * 64
        },
        {"Key": "mediation/rejected/pattern_mismatch/not-a-feed.csv"},
    ]

    assert load_sequence_high_watermarks(objects) == {"EU": 8}
