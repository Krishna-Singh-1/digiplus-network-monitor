"""
inspect_csv.py - DigiPlus IT, Night Shift Handover
===================================================
A small, read-only utility that inspects data/kpi_5min.csv BEFORE any real
processing is written.

It streams the file one row at a time (the full file is never loaded into
memory) and prints:
  * the column names
  * the first 10 rows
  * the total number of data rows
  * missing/empty values per column
  * invalid timestamps
  * the minimum / maximum timestamp
  * duplicate readings, using the composite key (cell_id, ts), and which
    copy "wins" under rule R1 (the row with the highest ingest_seq)
  * simple per-column summary statistics

Known schema (from the dataset description):
    ingest_seq, ts, cell_id, dl_bytes_total, prb_util, rrc_conn,
    drop_calls, call_attempts, avail_sec

Run from the project root:
    python inspect_csv.py

Only the standard library is used. The CSV is opened read-only.
"""

import csv
import math
import os
import sys
from datetime import datetime, timezone

CSV_PATH = os.path.join("data", "kpi_5min.csv")

# The three columns this script relies on. They are checked against the
# real header, so a wrong or missing name is reported instead of crashing.
CELL_COLUMN = "cell_id"       # which cell produced the reading
TIME_COLUMN = "ts"            # ISO 8601 UTC, e.g. 2026-12-07T00:00:00Z
SEQ_COLUMN = "ingest_seq"     # order in which the reading was ingested

PREVIEW_ROWS = 10             # how many rows to show at the top
MAX_DISTINCT_TRACKED = 1000   # cap on distinct values remembered per column
MAX_PROBLEM_EXAMPLES = 5      # how many examples of each problem to print
MAX_DUPLICATE_GROUPS_SHOWN = 3  # duplicated readings shown in full
MAX_CSV_ERRORS = 1000         # stop if the file is badly broken


# --------------------------------------------------------------------------
# Small helper functions
# --------------------------------------------------------------------------

def is_missing(value):
    """True if a value is None, empty, or only spaces."""
    return value is None or value.strip() == ""


def to_number(value):
    """Return the value as a finite float, or None if it is not numeric."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def parse_iso_timestamp(text):
    """Parse an ISO 8601 timestamp such as '2026-12-07T00:00:00Z'.

    Returns a naive datetime in UTC, or None if the text is empty or is not
    a valid ISO 8601 timestamp.
    """
    text = text.strip()
    if not text:
        return None
    try:
        # Older Python versions do not accept a trailing 'Z', so swap it
        # for the equivalent '+00:00'.
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        # Convert to UTC and drop the tz so all values compare cleanly.
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def is_malformed_row(row, columns):
    """DictReader puts extra fields under the key None and fills missing
    trailing fields with None. Either means the row is malformed."""
    too_many = row.get(None) is not None
    too_few = any(row.get(name) is None for name in columns)
    return too_many or too_few


def make_reading_key(row):
    """Build the duplicate key (cell_id, ts) as one string.

    Returns None if the cell_id is empty or the timestamp is invalid, because
    such a row cannot be reliably identified.
    The timestamp is parsed first, so '...T00:00:00Z' and '...T00:00:00+00:00'
    count as the same instant.
    """
    cell_value = row[CELL_COLUMN].strip()
    parsed_time = parse_iso_timestamp(row[TIME_COLUMN])
    if not cell_value or parsed_time is None:
        return None
    return cell_value + "|" + parsed_time.isoformat()


# --------------------------------------------------------------------------
# Per-column statistics holder
# --------------------------------------------------------------------------

class ColumnStats:
    """Streaming statistics for one column (constant memory, except the
    capped set of distinct values)."""

    def __init__(self):
        self.missing = 0
        self.numeric_count = 0
        self.numeric_sum = 0.0
        self.numeric_min = None
        self.numeric_max = None
        self.text_count = 0
        self.distinct_values = set()
        self.distinct_overflow = False   # True once we stop tracking

    def add(self, value):
        if is_missing(value):
            self.missing += 1
            return

        number = to_number(value)
        if number is not None:
            self.numeric_count += 1
            self.numeric_sum += number
            if self.numeric_min is None or number < self.numeric_min:
                self.numeric_min = number
            if self.numeric_max is None or number > self.numeric_max:
                self.numeric_max = number
        else:
            self.text_count += 1

        # Remember distinct values, but only up to a cap, to protect memory.
        if not self.distinct_overflow:
            self.distinct_values.add(value.strip())
            if len(self.distinct_values) > MAX_DISTINCT_TRACKED:
                self.distinct_overflow = True
                self.distinct_values.clear()


# --------------------------------------------------------------------------
# Reading the file
# --------------------------------------------------------------------------

def check_file(path):
    """Return an error message (str) if the file is unusable, else None."""
    if not os.path.exists(path):
        return (f"File not found: {path}\n"
                "Run this script from the project root and make sure the CSV "
                "is in the 'data' folder.")
    if not os.path.isfile(path):
        return f"Path exists but is not a regular file: {path}"
    if os.path.getsize(path) == 0:
        return f"File is empty (0 bytes): {path}"
    return None


def validate_header(columns):
    """Return a list of warning strings about the header (may be empty)."""
    warnings = []
    if len(columns) < 2:
        warnings.append("Header has fewer than 2 columns - is the delimiter a comma?")
    blank = [i for i, name in enumerate(columns) if not name.strip()]
    if blank:
        warnings.append(f"Blank column name(s) at position(s): {blank}")
    seen = set()
    for name in columns:
        if name in seen:
            warnings.append(f"Duplicate column name in header: '{name}' "
                            "(later one overwrites earlier in DictReader)")
        seen.add(name)
    for needed in (CELL_COLUMN, TIME_COLUMN, SEQ_COLUMN):
        if needed not in columns:
            warnings.append(f"Expected column '{needed}' was not found in the header")
    return warnings


def scan_file(reader, columns):
    """Stream through every data row once and collect all the statistics.

    Returns a dictionary of results.
    """
    has_cell = CELL_COLUMN in columns
    has_time = TIME_COLUMN in columns
    has_seq = SEQ_COLUMN in columns
    can_check_duplicates = has_cell and has_time

    column_stats = {name: ColumnStats() for name in columns}

    preview_rows = []
    total_rows = 0
    malformed_rows = 0
    malformed_examples = []
    csv_errors = 0

    # Duplicate tracking. One dictionary entry per unique reading:
    #   key   = "cell_id|ts"
    #   value = [copies_seen, highest_ingest_seq, fingerprint, has_conflict]
    # This is the only structure that grows with the size of the file.
    readings = {}
    duplicate_example_keys = []    # first few duplicated keys, for display
    tied_seq_rows = 0              # duplicate copies equal to the best seq
    invalid_seq_rows = 0           # ingest_seq missing or not a number
    rows_without_valid_key = 0     # could not be checked for duplicates

    # Timestamp checks
    min_time = None
    max_time = None
    valid_time_count = 0
    invalid_time_rows = 0
    invalid_time_examples = []
    out_of_order_rows = 0          # row older than the newest seen so far

    while True:
        # --- read next row, surviving low-level CSV errors ---
        try:
            row = next(reader)
        except StopIteration:
            break
        except csv.Error as error:
            csv_errors += 1
            malformed_rows += 1
            if len(malformed_examples) < MAX_PROBLEM_EXAMPLES:
                malformed_examples.append(f"line {reader.line_num}: csv error: {error}")
            if csv_errors >= MAX_CSV_ERRORS:
                print("Too many CSV parsing errors - stopping early.")
                break
            continue

        total_rows += 1

        # --- structural check ---
        if is_malformed_row(row, columns):
            malformed_rows += 1
            if len(malformed_examples) < MAX_PROBLEM_EXAMPLES:
                problem = "too many fields" if row.get(None) is not None else "too few fields"
                malformed_examples.append(f"line {reader.line_num}: {problem}")
            continue  # keep statistics clean: skip malformed rows

        # --- first rows for the preview ---
        if len(preview_rows) < PREVIEW_ROWS:
            preview_rows.append(dict(row))

        # --- per-column statistics ---
        for name in columns:
            column_stats[name].add(row[name])

        # --- timestamp validity, range and ordering ---
        parsed_time = None
        if has_time:
            parsed_time = parse_iso_timestamp(row[TIME_COLUMN])
            if parsed_time is None:
                invalid_time_rows += 1
                if len(invalid_time_examples) < MAX_PROBLEM_EXAMPLES:
                    shown = row[TIME_COLUMN].strip() or "<empty>"
                    invalid_time_examples.append(f"line {reader.line_num}: {shown}")
            else:
                valid_time_count += 1
                if max_time is not None and parsed_time < max_time:
                    out_of_order_rows += 1   # arrived after a newer reading
                if min_time is None or parsed_time < min_time:
                    min_time = parsed_time
                if max_time is None or parsed_time > max_time:
                    max_time = parsed_time

        # --- ingest_seq validity ---
        seq_number = None
        if has_seq:
            seq_number = to_number(row[SEQ_COLUMN])
            if seq_number is None:
                invalid_seq_rows += 1

        # --- duplicate detection on (cell_id, ts) ---
        if can_check_duplicates:
            key = make_reading_key(row)
            if key is None:
                rows_without_valid_key += 1
                continue

            # Fingerprint of the measurements, EXCLUDING ingest_seq (which
            # always differs between copies). It lets us tell exact repeats
            # from copies whose values disagree.
            fingerprint = hash(tuple(row[name] for name in columns if name != SEQ_COLUMN))

            entry = readings.get(key)
            if entry is None:
                readings[key] = [1, seq_number, fingerprint, False]
            else:
                entry[0] += 1                      # one more copy
                if entry[2] != fingerprint:
                    entry[3] = True                # values differ
                if seq_number is not None:
                    if entry[1] is None or seq_number > entry[1]:
                        entry[1] = seq_number      # new R1 winner so far
                    elif seq_number == entry[1]:
                        tied_seq_rows += 1         # R1 cannot pick a winner
                if entry[0] == 2 and len(duplicate_example_keys) < MAX_DUPLICATE_GROUPS_SHOWN:
                    duplicate_example_keys.append(key)

    return {
        "column_stats": column_stats,
        "preview_rows": preview_rows,
        "total_rows": total_rows,
        "malformed_rows": malformed_rows,
        "malformed_examples": malformed_examples,
        "readings": readings,
        "duplicate_example_keys": duplicate_example_keys,
        "tied_seq_rows": tied_seq_rows,
        "invalid_seq_rows": invalid_seq_rows,
        "rows_without_valid_key": rows_without_valid_key,
        "min_time": min_time,
        "max_time": max_time,
        "valid_time_count": valid_time_count,
        "invalid_time_rows": invalid_time_rows,
        "invalid_time_examples": invalid_time_examples,
        "out_of_order_rows": out_of_order_rows,
    }


def summarize_duplicates(readings):
    """Turn the readings dictionary into simple duplicate numbers."""
    duplicated_groups = 0       # unique (cell_id, ts) combinations seen 2+ times
    duplicate_rows = 0          # extra copies beyond the first of each group
    most_copies = 1
    conflicting_groups = 0      # groups whose copies have different values
    groups_without_winner = 0   # groups where no copy had a valid ingest_seq
    copies_histogram = {}       # copies -> number of groups

    for copies, best_seq, _fingerprint, has_conflict in readings.values():
        if copies < 2:
            continue
        duplicated_groups += 1
        duplicate_rows += copies - 1
        most_copies = max(most_copies, copies)
        copies_histogram[copies] = copies_histogram.get(copies, 0) + 1
        if has_conflict:
            conflicting_groups += 1
        if best_seq is None:
            groups_without_winner += 1

    return {
        "duplicated_groups": duplicated_groups,
        "duplicate_rows": duplicate_rows,
        "most_copies": most_copies,
        "conflicting_groups": conflicting_groups,
        "groups_without_winner": groups_without_winner,
        "copies_histogram": copies_histogram,
    }


def collect_duplicate_examples(path, columns, example_keys):
    """Second streaming pass: gather every copy of a few duplicated readings
    so they can be displayed. Only the rows for those few keys are kept.

    Returns {key: [(line_number, row), ...]}.
    """
    wanted = {key: [] for key in example_keys}
    if not wanted:
        return wanted

    with open(path, "r", newline="", encoding="utf-8-sig", errors="replace") as csv_file:
        reader = csv.DictReader(csv_file)
        _ = reader.fieldnames
        errors = 0
        while True:
            try:
                row = next(reader)
            except StopIteration:
                break
            except csv.Error:
                errors += 1
                if errors >= MAX_CSV_ERRORS:
                    break
                continue
            if is_malformed_row(row, columns):
                continue
            key = make_reading_key(row)
            if key in wanted:
                wanted[key].append((reader.line_num, dict(row)))
    return wanted


# --------------------------------------------------------------------------
# Printing the report
# --------------------------------------------------------------------------

def print_section(title):
    print()
    print("=" * 70)
    print(title)
    print("=" * 70)


def print_columns(columns):
    print_section("COLUMNS")
    print(f"{len(columns)} columns found:")
    for position, name in enumerate(columns, start=1):
        print(f"  {position:>2}. {name}")


def print_preview(columns, preview_rows):
    print_section(f"FIRST {PREVIEW_ROWS} ROWS")
    if not preview_rows:
        print("No valid data rows to show.")
        return
    width = max(len(name) for name in columns)
    for number, row in enumerate(preview_rows, start=1):
        print(f"--- Row {number} ---")
        for name in columns:
            print(f"  {name:<{width}} : {row[name]}")


def print_key_columns(columns):
    print_section("KEY COLUMNS USED")
    for role, name in (("Cell identifier", CELL_COLUMN),
                       ("Timestamp", TIME_COLUMN),
                       ("Ingest sequence", SEQ_COLUMN)):
        status = "found" if name in columns else "NOT FOUND"
        print(f"  {role:<16}: {name}  ({status})")
    if CELL_COLUMN not in columns or TIME_COLUMN not in columns:
        print("  -> Duplicate detection needs cell_id and ts; it will be skipped.")


def print_row_counts(results):
    print_section("ROW COUNTS")
    print(f"  Total data rows (excluding header) : {results['total_rows']:,}")
    print(f"  Malformed rows                     : {results['malformed_rows']:,}")
    for example in results["malformed_examples"]:
        print(f"      e.g. {example}")


def print_missing_values(columns, column_stats, total_rows):
    print_section("MISSING / EMPTY VALUES PER COLUMN")
    width = max(len(name) for name in columns)
    for name in columns:
        missing = column_stats[name].missing
        percent = (missing / total_rows * 100) if total_rows else 0.0
        print(f"  {name:<{width}} : {missing:>10,}  ({percent:5.2f}%)")


def print_timestamp_report(results, columns):
    print_section(f"TIMESTAMPS (column '{TIME_COLUMN}', ISO 8601 UTC)")
    if TIME_COLUMN not in columns:
        print("  Skipped: timestamp column not found.")
        return

    print(f"  Valid timestamps    : {results['valid_time_count']:,}")
    print(f"  Invalid timestamps  : {results['invalid_time_rows']:,}  (empty or not ISO 8601)")
    for example in results["invalid_time_examples"]:
        print(f"      e.g. {example}")

    if results["min_time"] is None:
        print("  No valid timestamps, so no min/max can be reported.")
        return

    low, high = results["min_time"], results["max_time"]
    print(f"  Minimum timestamp   : {low.isoformat()}Z")
    print(f"  Maximum timestamp   : {high.isoformat()}Z")
    print(f"  Time span           : {high - low}")
    print(f"  Rows older than a previously seen row : {results['out_of_order_rows']:,}"
          "  (hint: out-of-order / late arrivals)")


def print_duplicate_report(results, duplicate_summary, columns, example_rows):
    print_section(f"DUPLICATE READINGS (key = {CELL_COLUMN}, {TIME_COLUMN})")
    if CELL_COLUMN not in columns or TIME_COLUMN not in columns:
        print("  Skipped: cell_id and/or ts column not found.")
        return

    readings = results["readings"]
    print(f"  Unique (cell_id, ts) readings           : {len(readings):,}")
    print(f"  Duplicated combinations                 : {duplicate_summary['duplicated_groups']:,}")
    print(f"  Duplicate rows (extra copies in total)  : {duplicate_summary['duplicate_rows']:,}")
    print(f"  Most copies of one combination          : {duplicate_summary['most_copies']:,}")
    for copies in sorted(duplicate_summary["copies_histogram"]):
        count = duplicate_summary["copies_histogram"][copies]
        print(f"      combinations with {copies} copies : {count:,}")
    print(f"  Combinations whose copies differ in values : {duplicate_summary['conflicting_groups']:,}")
    print(f"  Rows skipped (empty cell_id / invalid ts)  : {results['rows_without_valid_key']:,}")

    print()
    print(f"  Rule R1: for each duplicated combination, the copy with the HIGHEST")
    print(f"  {SEQ_COLUMN} wins; the other copies are discarded.")
    if SEQ_COLUMN not in columns:
        print(f"  Cannot apply R1: column '{SEQ_COLUMN}' not found.")
        return
    winners = duplicate_summary["duplicated_groups"] - duplicate_summary["groups_without_winner"]
    print(f"  Winning readings identified                : {winners:,}")
    print(f"  Losing rows that R1 would discard          : {duplicate_summary['duplicate_rows']:,}")
    print(f"  Groups with no valid {SEQ_COLUMN}           : {duplicate_summary['groups_without_winner']:,}")
    print(f"  Rows with invalid {SEQ_COLUMN} (whole file) : {results['invalid_seq_rows']:,}")
    print(f"  Copies tied with the best {SEQ_COLUMN}      : {results['tied_seq_rows']:,}"
          "  (R1 cannot choose between these)")

    # Show a few duplicated readings in full, with the winner marked.
    if example_rows:
        print()
        print(f"  Examples (first {len(example_rows)} duplicated combinations found):")
        width = max(len(name) for name in columns)
        for key, copies in example_rows.items():
            best_seq = results["readings"][key][1]
            print(f"    Key {key}  ->  {len(copies)} copies")
            for line_number, row in copies:
                seq_number = to_number(row[SEQ_COLUMN])
                marker = "WINNER" if (best_seq is not None and seq_number == best_seq) else "discard"
                values = ", ".join(f"{name}={row[name]}" for name in columns
                                   if name not in (CELL_COLUMN, TIME_COLUMN))
                print(f"      [{marker:<7}] line {line_number}: {values}")


def print_summary_statistics(columns, column_stats, total_rows):
    print_section("SUMMARY STATISTICS PER COLUMN")
    for name in columns:
        stats = column_stats[name]
        filled = total_rows - stats.missing
        print(f"  [{name}]")
        if filled <= 0:
            print("      (no non-empty values)")
            continue

        # Treat a column as numeric if most of its filled values are numbers.
        if stats.numeric_count >= stats.text_count and stats.numeric_count > 0:
            mean = stats.numeric_sum / stats.numeric_count
            extra = f", {stats.text_count:,} non-numeric" if stats.text_count else ""
            print(f"      type    : numeric ({stats.numeric_count:,} numeric values{extra})")
            print(f"      min/max : {stats.numeric_min:g} / {stats.numeric_max:g}")
            print(f"      mean    : {mean:.4f}")
        else:
            extra = f", {stats.numeric_count:,} numeric" if stats.numeric_count else ""
            print(f"      type    : text ({stats.text_count:,} text values{extra})")

        if stats.distinct_overflow:
            print(f"      distinct: more than {MAX_DISTINCT_TRACKED:,}")
        else:
            print(f"      distinct: {len(stats.distinct_values):,}")


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def main():
    problem = check_file(CSV_PATH)
    if problem:
        print(problem)
        return 1

    print(f"Inspecting: {CSV_PATH}  ({os.path.getsize(CSV_PATH) / 1_048_576:.1f} MB)")

    try:
        # utf-8-sig removes a BOM if present; errors="replace" avoids crashes
        # on odd bytes; newline="" is what the csv module expects.
        with open(CSV_PATH, "r", newline="", encoding="utf-8-sig", errors="replace") as csv_file:
            reader = csv.DictReader(csv_file)

            try:
                columns = reader.fieldnames
            except csv.Error as error:
                print(f"Could not read the header: {error}")
                return 1

            if not columns:
                print("The file has no header row (it may contain only blank lines).")
                return 1

            for warning in validate_header(columns):
                print(f"WARNING: {warning}")

            results = scan_file(reader, columns)

        duplicate_summary = summarize_duplicates(results["readings"])

        # Second (also streaming) pass, only to display a few duplicate groups.
        example_rows = {}
        if CELL_COLUMN in columns and TIME_COLUMN in columns and SEQ_COLUMN in columns:
            example_rows = collect_duplicate_examples(
                CSV_PATH, columns, results["duplicate_example_keys"])

    except PermissionError:
        print(f"Permission denied while reading {CSV_PATH}")
        return 1
    except OSError as error:
        print(f"Could not read {CSV_PATH}: {error}")
        return 1
    except KeyboardInterrupt:
        print("\nInterrupted by user.")
        return 1

    if results["total_rows"] == 0:
        print_columns(columns)
        print("\nThe file has a header but no data rows.")
        return 1

    print_columns(columns)
    print_preview(columns, results["preview_rows"])
    print_key_columns(columns)
    print_row_counts(results)
    print_missing_values(columns, results["column_stats"], results["total_rows"])
    print_timestamp_report(results, columns)
    print_duplicate_report(results, duplicate_summary, columns, example_rows)
    print_summary_statistics(columns, results["column_stats"], results["total_rows"])
    print("\nDone. (The CSV file was not modified.)")
    return 0


if __name__ == "__main__":
    sys.exit(main())