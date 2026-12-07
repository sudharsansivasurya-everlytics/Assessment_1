"""Filename and CSV checks for Actives feed files, with no MinIO dependency."""

import csv
import gzip
import io
import re
import zlib
from collections.abc import Iterator
from typing import BinaryIO


# These are fixed assessment rules, so keep them as source-code constants rather than Airflow Variables.
CSV_DELIMITER = ";"  # Actives feed columns are separated by semicolons.
TEXT_ENCODING = "utf-8-sig"  # Accept UTF-8 text with or without a byte-order mark.

# Names follow REGION_INSTANCE_Feed_SEQUENCE_YYYYMMDDHHMMSS.csv[.gz].
# Capturing region and sequence lets the DAG enforce increasing sequences per region.
FILENAME_PATTERN = re.compile(
    r"^(?P<region>[A-Za-z]+)_(?P<instance>[0-9]+)_"
    r"(?P<feed>Active|Actives)_(?P<sequence>[0-9]+)_"
    r"(?P<timestamp>[0-9]{14})\.csv(?:\.gz)?$"
)

# The header must match all 46 assessment columns exactly and in this order.
EXPECTED_COLUMNS = (
    "CompanyID",
    "CompanyName",
    "InvoiceNumber",
    "BusinessUnitName",
    "DepartmentName",
    "CostCenterName",
    "CommercialOfferName",
    "BusinessUnitLevel",
    "BusinessUnitTAG",
    "SharedBalanceUsed",
    "AccountNumber",
    "CustomerNumber",
    "MSISDN",
    "ProductStatus",
    "ProvProductType",
    "ActivationDate",
    "LastProductStatusChangeDate",
    "CommercialOfferDescription",
    "LastTrafficDate",
    "ProductID",
    "ICCID",
    "ExtraMSISDN_1",
    "ExtraCreationDate_1",
    "ExtraMSISDN_2",
    "ExtraCreationDate_2",
    "ExtraMSISDN_3",
    "ExtraCreationDate_3",
    "ExtraMSISDN_4",
    "ExtraCreationDate_4",
    "PlanName",
    "PlanStartDate",
    "Carrier_Name",
    "CDP_Platform",
    "Carrier_AccountNo",
    "ProviderName",
    "Type",
    "Profile_version",
    "Rate_Plan_Name",
    "Rate_Plan_Code_ID",
    "Zone_Type",
    "Whitelisted_Zones",
    "Blacklisted_Zones",
    "SIM_Batch",
    "SIM_Vendor",
    "Sim_Type",
    "EID",
)


class _NotTextFormat(ValueError):
    """Internal signal for bytes that are not readable text with the expected CSV structure."""


def _checked_text_lines(text_stream) -> Iterator[str]:
    """Reject binary control characters before passing text lines to the CSV reader."""
    for line in text_stream:
        # NUL bytes often indicate a binary file, even when its filename ends in .csv.
        if "\x00" in line:
            raise _NotTextFormat("The file contains a NUL byte.")
        # Tabs and line endings are valid text; other ASCII control characters are not.
        if any(
            ord(character) < 32 and character not in "\t\r\n"
            for character in line
        ):
            raise _NotTextFormat("The file contains a non-text control character.")
        yield line


def _inspect_csv(
    file_stream: BinaryIO,
    filename: str,
) -> tuple[list[str] | None, int, bool]:
    """Read the whole CSV and report its header, data rows, and row-width errors."""
    file_stream.seek(0)  # Start from the beginning because the download/hash step already read the bytes.
    # Gzip files must be decompressed before their text and CSV contents can be checked.
    if filename.endswith(".csv.gz"):
        binary_stream = gzip.GzipFile(fileobj=file_stream, mode="rb")
    else:
        binary_stream = file_stream

    # Decode strictly as UTF-8; utf-8-sig also accepts files with a UTF-8 BOM at the beginning.
    text_stream = io.TextIOWrapper(
        binary_stream,
        encoding=TEXT_ENCODING,
        errors="strict",
        newline="",
    )

    try:
        # The assessment's feed is semicolon-delimited, and strict mode rejects malformed quoting.
        reader = csv.reader(
            _checked_text_lines(text_stream),
            delimiter=CSV_DELIMITER,
            strict=True,
        )
        header = next(reader, None)  # The first CSV row is the header; None means the file had no rows.
        data_row_count = 0
        wrong_field_count = False

        for row in reader:  # Check every remaining row so a later malformed row is not missed.
            if not row:
                continue  # Empty lines do not count as data rows.
            data_row_count += 1
            if header is not None and len(row) != len(header):
                wrong_field_count = True  # Remember a width mismatch and finish reading the file.

        return header, data_row_count, wrong_field_count
    finally:
        text_stream.close()  # Also closes the gzip/text wrappers so their resources are released.


def first_validation_failure(
    object_key: str,
    object_size: int,
    file_stream: BinaryIO,
) -> str | None:
    """Return the first failed assessment rule, or None when the file passes format checks."""
    filename = object_key.rsplit("/", 1)[-1]  # Validate only the filename, not any parent folder names.

    if FILENAME_PATTERN.fullmatch(filename) is None:
        return "pattern_mismatch"

    if object_size == 0:
        return "zero_size"

    # Parse enough of the file to find a data row (rule 3); unreadable text or broken gzip is rule 4.
    try:
        header, data_row_count, wrong_field_count = _inspect_csv(
            file_stream,
            filename,
        )
    except (
        UnicodeError,
        csv.Error,
        OSError,
        EOFError,
        zlib.error,
        _NotTextFormat,
    ):
        return "not_text_format"

    # Rule 3: a validly readable file must contain at least one data row after its header.
    if data_row_count == 0:
        return "header_only"

    # Rule 5: reject a missing, extra, misspelled, or out-of-order header column.
    if header != list(EXPECTED_COLUMNS):
        return "invalid_column_count"

    # Rule 6: also reject any data record whose number of fields differs from its header.
    if wrong_field_count:
        return "invalid_column_count"

    return None


def incoming_sort_key(object_info: dict) -> tuple:
    """Sort valid names by region and sequence so batch order matches feed order."""
    object_key = object_info["Key"]
    filename = object_key.rsplit("/", 1)[-1]
    match = FILENAME_PATTERN.fullmatch(filename)

    if match is None:
        # Put malformed names after valid names; they will still be rejected by the filename rule.
        return (1, "", -1, "", object_key)

    return (
        0,
        match.group("region").upper(),
        int(match.group("sequence")),
        match.group("timestamp"),
        object_key,
    )


def load_sequence_high_watermarks(processed_objects: list[dict]) -> dict[str, int]:
    """Find each region's greatest sequence among files already moved to an outcome prefix."""
    high_watermarks = {}

    for object_info in processed_objects:
        filename = object_info["Key"].rsplit("/", 1)[-1]
        # Rejected-name collision handling appends a checksum after the original filename.
        filename = re.sub(r"\.[0-9a-f]{64}$", "", filename)
        match = FILENAME_PATTERN.fullmatch(filename)
        if match is None:
            # A processed file with a nonconforming name has no usable region/sequence pair.
            continue

        region = match.group("region").upper()
        sequence = int(match.group("sequence"))
        high_watermarks[region] = max(sequence, high_watermarks.get(region, -1))

    return high_watermarks
