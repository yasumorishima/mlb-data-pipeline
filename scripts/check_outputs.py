"""Say what this run actually produced, and fail when a table went missing.

Why this exists
---------------
Every fetch step writes Parquet under ``MLB_PARQUET_ROOT``; the upload step
then pushes whatever files exist. A table that fetched nothing simply has no
file, so the upload skips it and Hugging Face keeps the previous copy. The
job stays green and nothing in the log says which table stopped arriving.

Measured 2026-09-21 (run 35565978836, conclusion "success"): the weekly job
was green while ``fg_batting`` / ``fg_pitching`` / ``fg_pitcher_plus``
fetched nothing for all 12 seasons and ``park_factors`` fetched nothing at
all - park_factors had never reached the dataset, and the FanGraphs tables
on Hugging Face were frozen at a 2026-04 snapshot ending with 2025.

So: print one line per expected table, put the same thing in the job
summary, and exit non-zero when an expected table is absent or empty unless
it is declared unreachable below.

``--ok-list`` writes the tables that are fine, one per line. The upload step
reads it and pushes only those, so one bad table does not cost the week's
refresh of every other table while the job still goes red.

Usage:
  python scripts/check_outputs.py --steps all --ok-list ok_tables.txt
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import FAILED_VALIDATION_DIRNAME, PARQUET_ROOT  # noqa: E402

# Which fetch step is responsible for which table. tests/test_check_outputs.py
# reads the fetch scripts and fails if one writes a table missing from here.
STEP_TABLES: dict[str, list[str]] = {
    "fangraphs": ["fg_batting", "fg_pitching", "fg_pitcher_plus"],
    "savant": [
        "sc_batter_exitvelo",
        "sc_pitcher_exitvelo",
        "sc_batter_expected",
        "sc_pitcher_expected",
        "sc_pitcher_arsenal",
        "sc_batted_ball",
        "sc_bat_tracking",
    ],
    "fielding": ["sprint_speed", "oaa", "oaa_team", "catcher"],
    "park": ["park_factors"],
    "statsapi": ["statsapi_batting", "statsapi_pitching"],
    "statcast": ["statcast_pitches"],
}

# The steps "all" runs. Mirrors the `if:` conditions in weekly_refresh.yml,
# which run everything except the heavy statcast pull on "all".
ALL_STEPS = ["fangraphs", "savant", "fielding", "park", "statsapi"]

# Tables whose source refuses this runner. Reported, but they do not fail
# the job, because nothing this run can do would change it.
#
# Each entry states what was measured and when. RECHECK_AFTER makes the
# exemption expire: past that date the audit fails until someone re-measures
# and either lifts the entry or moves the date. A permanent green exemption
# is the same disease this script exists to cure.
_FG_REASON = (
    "FanGraphs no longer serves the page pybaseball 2.2.7 reads. From "
    "2026-11-02 most weekly runs got an answer without a table (0 rows for "
    "every season; last seen on run 50745694652, 2026-12-21). Measured "
    "2026-12-22 from another datacenter address with the python-requests "
    "default: leaders-legacy.aspx redirects (308) to /leaders/major-league, "
    "which has no such table. Before that the runner got 403 for every "
    "season (runs of 2026-09-21 to 2026-10-26, and again 2026-11-30). "
    "statsapi_batting / statsapi_pitching carry the same measures."
)
KNOWN_UNREACHABLE: dict[str, str] = {
    "fg_batting": _FG_REASON,
    "fg_pitching": _FG_REASON,
    "fg_pitcher_plus": _FG_REASON,
}
RECHECK_AFTER = dt.date(2027, 6, 30)


def _selected_steps(raw: str) -> list[str] | None:
    """The steps this run fetched, or None if the string is not understood.

    None means "the gate does not know what this run did", which is a reason
    to fail rather than to pass quietly.
    """
    wanted = [s.strip().lower() for s in (raw or "").split(",") if s.strip()]
    if not wanted:
        return None
    steps: list[str] = []
    for token in wanted:
        if token == "all":
            steps.extend(s for s in ALL_STEPS if s not in steps)
        elif token in STEP_TABLES:
            if token not in steps:
                steps.append(token)
        else:
            return None
    return steps


def _files_for(table: str) -> list[Path]:
    """Every parquet a table wrote.

    ``write_dataframe`` puts them at PARQUET_ROOT/<table>/<table><suffix>.parquet,
    and statcast_pitches uses the suffix to partition by year, so match the
    whole directory rather than one exact filename.
    """
    return sorted((PARQUET_ROOT / table).glob(f"{table}*.parquet"))


def _row_count(path: Path) -> int | None:
    """Rows in one parquet file, read from the footer.

    ``pd.read_parquet(path, columns=[])`` looks like a cheap way to do this
    and is not: it hands back a frame with no columns and no rows, so every
    table reads as empty. There is deliberately no full-read fallback -
    statcast_pitches is 6.8M rows and materialising it to count would turn
    this check into the slowest step in the job. A file whose footer cannot
    be read is reported as unreadable, which fails.
    """
    try:
        import pyarrow.parquet as pq

        return pq.ParquetFile(path).metadata.num_rows
    except Exception:
        return None


HF_BASE = "https://huggingface.co/datasets/yasumorishima/mlb-stats/resolve/main/"
HF_RETRIES = 3
_sleep = time.sleep  # replaced in tests

# Tables written as one file per season. A narrower run writes fewer files
# but cannot delete the others on Hugging Face, so no season can vanish.
PARTITIONED = {"statcast_pitches"}


class SeasonCheckError(RuntimeError):
    """The seasons of a table could not be established."""


def _local_seasons(path: Path) -> set[int]:
    import pyarrow.parquet as pq

    try:
        col = pq.read_table(path, columns=["season"]).column("season")
    except Exception as e:  # missing column or unreadable
        raise SeasonCheckError(f"{path.name}: no readable season column ({e})") from e
    return {int(v) for v in col.to_pylist() if v is not None}


def _published_seasons(table: str) -> set[int] | None:
    """Seasons in the copy on Hugging Face, or None if there is no copy.

    Only a 404 means "nothing published yet". Any other failure raises: a
    check that switches itself off when Hugging Face misbehaves would
    guard nothing on exactly the weeks something is already wrong.
    """
    import http.client
    import urllib.error
    import urllib.request

    import pyarrow as pa
    import pyarrow.parquet as pq

    # A blip on Hugging Face would otherwise cost that table the week, so
    # transient failures - 5xx / 429, a dropped connection, a body that
    # is not the parquet (an error page) - get a few more tries. A 404 or
    # another 4xx will not change on retry.
    last: Exception | None = None
    for attempt in range(HF_RETRIES):
        if attempt:
            _sleep(5 * attempt)
        req = urllib.request.Request(HF_BASE + f"{table}.parquet",
                                     headers={"User-Agent": "mlb-data-pipeline"})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                data = resp.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code != 429 and e.code < 500:
                raise SeasonCheckError(f"published {table}: HTTP {e.code}") from e
            last = e
            continue
        except (OSError, http.client.HTTPException) as e:
            last = e
            continue
        try:
            # pa.BufferReader, not io.BytesIO: a Python file object handed
            # to Arrow is released on one of its worker threads, which needs
            # the GIL. When that happens after the interpreter has finalised,
            # Python 3.12 kills the thread inside a destructor and the
            # process aborts (exit 134, runs 40275703412 and 47789254308);
            # Python 3.13 parks the thread and the process never exits
            # (seen in cloud 2026-12-07, gdb: PyReadableFile::~PyReadableFile
            # -> PyGILState_Ensure). A BufferReader is Arrow's own object.
            col = pq.read_table(pa.BufferReader(data), columns=["season"]).column("season")
        except Exception as e:
            last = SeasonCheckError(f"published {table} is not a parquet with a "
                                    f"season column ({e})")
            continue
        return {int(v) for v in col.to_pylist() if v is not None}
    raise SeasonCheckError(f"published {table}: gave up after {HF_RETRIES} "
                           f"attempts: {last}")


def _lost_seasons(table: str, files: list[Path]) -> list[int]:
    """Seasons the published copy has and this run's file does not.

    Every table except statcast_pitches is one file, and the upload replaces
    it whole. A manual run with a narrower --start-year / --end-year would
    therefore delete every season outside that range from the dataset, and
    nothing else in this audit would notice: the file exists and has rows.
    """
    if table in PARTITIONED:
        return []
    local: set[int] = set()
    for f in files:
        local |= _local_seasons(f)
    published = _published_seasons(table)
    if published is None:
        return []
    return sorted(published - local)


def _check_declarations() -> list[str]:
    """Problems with this file's own tables, before looking at any data."""
    problems = []
    known = {t for tables in STEP_TABLES.values() for t in tables}
    for table, reason in KNOWN_UNREACHABLE.items():
        if table not in known:
            problems.append(f"KNOWN_UNREACHABLE names {table!r}, which no step produces")
        if not str(reason).strip():
            problems.append(f"KNOWN_UNREACHABLE[{table!r}] has no reason")
    for step in ALL_STEPS:
        if step not in STEP_TABLES:
            problems.append(f"ALL_STEPS names {step!r}, which is not a step")
    return problems


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--steps", default="all",
                    help="comma separated, same value the workflow passes")
    ap.add_argument("--ok-list",
                    help="write the tables that are fine here, one per line")
    ap.add_argument("--today", help="override the date (tests only)")
    ap.add_argument(
        "--allow-lost-seasons", default="",
        help="comma separated tables that may drop seasons the published "
             "copy has. For a deliberate, checked run only; every other "
             "table is still refused.")
    args = ap.parse_args()
    allow_lost = {t.strip() for t in args.allow_lost_seasons.split(",") if t.strip()}
    known_tables = {t for tables in STEP_TABLES.values() for t in tables}
    unknown = sorted(allow_lost - known_tables)
    if unknown:
        print(f"ERROR: --allow-lost-seasons names unknown table(s): {', '.join(unknown)}")
        return 1

    today = (dt.date.fromisoformat(args.today) if args.today
             else dt.date.today())

    problems = _check_declarations()
    if problems:
        for line in problems:
            print(f"ERROR: {line}")
        return 1

    steps = _selected_steps(args.steps)
    if steps is None:
        print(f"ERROR: --steps {args.steps!r} names no fetch step this script "
              f"knows. Known: {', '.join(sorted(STEP_TABLES))}, or 'all'.")
        print("Refusing to report success on a run whose contents are unknown.")
        return 1

    lines: list[str] = []
    missing: list[str] = []
    excused: list[str] = []
    ok: list[str] = []

    for step in steps:
        for table in STEP_TABLES[step]:
            files = _files_for(table)
            reason = KNOWN_UNREACHABLE.get(table)

            # Checked before the unreachable excuse: that covers "the
            # source refused us", not "the data came back wrong".
            if (PARQUET_ROOT / FAILED_VALIDATION_DIRNAME / table).exists():
                missing.append(table)
                lines.append(f"| {table} | **FAILED VALIDATION** | "
                             f"step `{step}` refused to write it |")
                continue

            if not files:
                if reason:
                    excused.append(table)
                    lines.append(f"| {table} | not produced | declared unreachable |")
                else:
                    missing.append(table)
                    lines.append(f"| {table} | **MISSING** | step `{step}` produced no file |")
                continue

            counts = [_row_count(f) for f in files]
            if any(c is None for c in counts):
                # Unreadable is a failure even for a declared-unreachable
                # table: the excuse covers "no file", not "a broken file".
                missing.append(table)
                lines.append(f"| {table} | **UNREADABLE** | "
                             f"{len(files)} file(s), at least one footer could not be read |")
                continue

            rows = sum(counts)
            if rows == 0:
                missing.append(table)
                lines.append(f"| {table} | **EMPTY** | "
                             f"{len(files)} file(s) written with 0 rows |")
                continue

            lost_note = ""
            try:
                lost = _lost_seasons(table, files)
            except SeasonCheckError as e:
                missing.append(table)
                lines.append(f"| {table} | **UNVERIFIED** | {e} |")
                continue
            if lost and table in allow_lost:
                print(f"WARNING: {table} drops published season(s) "
                      f"{', '.join(map(str, lost))}; allowed by --allow-lost-seasons")
                lost_note = f", drops {', '.join(map(str, lost))} (allowed)"
            elif lost:
                missing.append(table)
                lines.append(f"| {table} | **LOST SEASONS** | published copy has "
                             f"{', '.join(map(str, lost))}, this run does not |")
                continue

            ok.append(table)
            size_mb = sum(f.stat().st_size for f in files) / 1e6
            note = f"{size_mb:.1f} MB"
            if len(files) > 1:
                note += f", {len(files)} files"
            note += lost_note
            lines.append(f"| {table} | {rows:,} rows | {note} |")

    expired = excused and today > RECHECK_AFTER

    header = ["| table | this run | note |", "|---|---|---|"]
    body = "\n".join(header + lines)
    print("\nOutputs produced by this run")
    print(body)

    if args.ok_list:
        Path(args.ok_list).write_text(
            "".join(f"{t}\n" for t in ok), encoding="utf-8")
        print(f"\nWrote {len(ok)} uploadable table(s) to {args.ok_list}")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write("## Tables produced by this run\n\n")
            fh.write(body + "\n\n")
            if excused:
                fh.write(f"Declared unreachable, so the copy already on Hugging Face "
                         f"stays as it is: {', '.join(sorted(excused))}. "
                         f"Re-measure by {RECHECK_AFTER.isoformat()}.\n\n")
            if missing:
                fh.write(f"**Missing, empty or unreadable, or lost seasons: "
                         f"{', '.join(sorted(missing))}** - not uploaded.\n\n")
            if expired:
                fh.write(f"**The unreachable declaration expired on "
                         f"{RECHECK_AFTER.isoformat()}.**\n\n")

    if excused:
        print(f"\nDeclared unreachable ({', '.join(sorted(excused))}); the copy "
              f"already on Hugging Face stays as it is.")
        print(f"  {_FG_REASON}")
        print(f"  Re-measure by {RECHECK_AFTER.isoformat()}.")

    if expired:
        print(f"\nERROR: the unreachable declaration for "
              f"{', '.join(sorted(excused))} expired on "
              f"{RECHECK_AFTER.isoformat()}.")
        print("Re-measure whether the source is still blocked, then lift the "
              "entry or move RECHECK_AFTER in scripts/check_outputs.py.")
        return 1

    if missing:
        print(f"\nERROR: expected table(s) missing, empty or unreadable, or lost seasons: "
              f"{', '.join(sorted(missing))}")
        print("Those are not uploaded; the rest of this run still is. "
              "The job fails so the gap is visible instead of silently "
              "leaving the previous copy in place.")
        return 1

    print("\nEvery expected table was produced.")
    return 0


def _exit(code: int) -> None:
    """Leave with ``code`` without running the interpreter's teardown.

    Twice (2026-10-26 run 40275703412, 2026-12-07 run 47789254308) the audit
    printed its verdict, main() returned 0, and the process then aborted
    while the interpreter was shutting down ("terminate called without an
    active exception", exit 134). The known cause is removed in
    _published_seasons (see the BufferReader comment); this keeps any other
    library's teardown from overruling the verdict the same way. The step
    went red on a verdict of "everything is fine" and dbt Marts was
    skipped that week. The verdict is main()'s return value; nothing after
    it is part of the audit, so hand that value to the OS directly.
    An exception inside main() never reaches this and still ends as a
    traceback with a non-zero exit.
    """
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


if __name__ == "__main__":
    _exit(main())
