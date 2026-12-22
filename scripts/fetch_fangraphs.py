"""
Fetch FanGraphs season-level stats (batting + pitching + pitcher plus).

Superset: fetches ALL columns from pybaseball (not curated lists),
maps FanGraphs IDs to MLBAM IDs, saves CSV + loads to BQ.

Tables produced:
  mlb_shared.fg_batting         -- all FG batting stats (qual=50)
  mlb_shared.fg_pitching        -- all FG pitching stats (qual=30)
  mlb_shared.fg_pitcher_plus    -- Stuff+/Location+/Pitching+ per pitch type (2020+)

Usage:
  python scripts/fetch_fangraphs.py
  python scripts/fetch_fangraphs.py --batting-only
  python scripts/fetch_fangraphs.py --no-bq
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pandas as pd
import pybaseball as pb

from config import (
    mark_failed_validation,
    DATA_DIR,
    DATA_TARGET,
    END_SEASON,
    START_SEASON,
    fetch_with_retry,
    map_fg_to_mlbam,
    validate_bq_table,
    validate_dataframe,
    write_dataframe,
)

pb.cache.enable()

# Budget: FanGraphs fetch is one step within the 180-min job
BUDGET_MIN = 60


def _log_elapsed(label: str, start: float, budget_min: int = BUDGET_MIN):
    elapsed_min = (time.time() - start) / 60
    print(f"  [{label}] elapsed: {elapsed_min:.1f} min / {budget_min} min budget")
    if elapsed_min > budget_min * 0.8:
        print(f"  ⚠️ WARNING: {label} used {elapsed_min:.0f}/{budget_min} min "
              f"({elapsed_min / budget_min * 100:.0f}%) — timeout risk!")


# =====================================================================
# Pitcher Plus: per-pitch-type Stuff+/Location+/Pitching+
# =====================================================================
PITCH_TYPES = ["FA", "SI", "SL", "CH", "CU", "FC", "FS", "KC"]
PLUS_OVERALL = ["Stuff+", "Location+", "Pitching+"]
PLUS_PER_PITCH = []
for _pt in PITCH_TYPES:
    PLUS_PER_PITCH.extend([f"Stf+ {_pt}", f"Loc+ {_pt}", f"Pit+ {_pt}"])


def _season(func, year: int, qual: int) -> pd.DataFrame:
    """One season, or an error. FanGraphs answers the old leaderboard address
    with a page pybaseball finds no table in (since 2026-11-02): an empty
    frame, not an exception, which used to be logged as "Saved (0 rows)"."""
    df = fetch_with_retry(func, year, year, qual=qual)
    if df is None or len(df) == 0:
        raise RuntimeError("0 rows: the page answered but held no table")
    return df


# =====================================================================
# Batting
# =====================================================================
def fetch_batting(
    start: int = START_SEASON,
    end: int = END_SEASON,
) -> pd.DataFrame:
    """Fetch FanGraphs batting stats — ALL columns, qual=50."""
    print(f"FanGraphs batting {start}-{end} ...")
    frames = []
    for year in range(start, end + 1):
        try:
            df = _season(pb.batting_stats, year, qual=50)
            df["Season"] = year
            frames.append(df)
            time.sleep(2)
            print(f"  [{year}] {len(df)} batters, {len(df.columns)} cols")
        except Exception as e:
            print(f"  [{year}] skipped: {e}")

    if not frames:
        print("ERROR: No batting data")
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)

    # Rename for consistency
    combined = combined.rename(columns={"Season": "season", "Name": "name"})

    # Map to MLBAM ID (keeps both name and player_id)
    if "IDfg" in combined.columns:
        combined = map_fg_to_mlbam(combined)

    out = DATA_DIR / "fg_batting.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows, {len(combined.columns)} cols)")
    return combined


# =====================================================================
# Pitching
# =====================================================================
def fetch_pitching(
    start: int = START_SEASON,
    end: int = END_SEASON,
) -> pd.DataFrame:
    """Fetch FanGraphs pitching stats — ALL columns, qual=30."""
    print(f"FanGraphs pitching {start}-{end} ...")
    frames = []
    for year in range(start, end + 1):
        try:
            df = _season(pb.pitching_stats, year, qual=30)
            df["Season"] = year
            frames.append(df)
            time.sleep(2)
            print(f"  [{year}] {len(df)} pitchers, {len(df.columns)} cols")
        except Exception as e:
            print(f"  [{year}] skipped: {e}")

    if not frames:
        print("ERROR: No pitching data")
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.rename(columns={"Season": "season", "Name": "name"})

    if "IDfg" in combined.columns:
        combined = map_fg_to_mlbam(combined)

    out = DATA_DIR / "fg_pitching.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows, {len(combined.columns)} cols)")
    return combined


# =====================================================================
# Pitcher Plus (Stuff+/Location+/Pitching+ per pitch type, 2020+)
# =====================================================================
def fetch_pitcher_plus(
    start: int = 2020,
    end: int = END_SEASON,
) -> pd.DataFrame:
    """Fetch per-pitch-type Stuff+/Location+/Pitching+ (2020+)."""
    print(f"Pitcher Plus stats {start}-{end} ...")
    frames = []
    for year in range(max(start, 2020), end + 1):
        try:
            df = _season(pb.pitching_stats, year, qual=30)
        except Exception as e:
            print(f"  [{year}] skipped: {e}")
            continue

        # Extract IDfg + name + overall plus + per-pitch plus
        keep = ["IDfg", "Name"]
        keep += [c for c in PLUS_OVERALL if c in df.columns]
        keep += [c for c in PLUS_PER_PITCH if c in df.columns]
        df = df[[c for c in keep if c in df.columns]].copy()
        df["season"] = year

        frames.append(df)
        print(f"  [{year}] {len(df)} pitchers, {len(df.columns)} cols")
        time.sleep(2)

    if not frames:
        print("  No pitcher plus data (available from 2020)")
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    combined = combined.rename(columns={"Name": "name"})

    if "IDfg" in combined.columns:
        combined = map_fg_to_mlbam(combined)

    out = DATA_DIR / "fg_pitcher_plus.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows, {len(combined.columns)} cols)")
    return combined


# =====================================================================
# Main
# =====================================================================
def main():
    parser = argparse.ArgumentParser(description="Fetch FanGraphs stats -> CSV + BQ")
    parser.add_argument("--start-year", type=int, default=START_SEASON)
    parser.add_argument("--end-year", type=int, default=END_SEASON)
    parser.add_argument("--no-bq", action="store_true")
    parser.add_argument("--batting-only", action="store_true")
    parser.add_argument("--pitching-only", action="store_true")
    parser.add_argument("--plus-only", action="store_true")
    args = parser.parse_args()

    run_all = not (args.batting_only or args.pitching_only or args.plus_only)

    t0 = time.time()
    bat_df = pd.DataFrame()
    pit_df = pd.DataFrame()
    plus_df = pd.DataFrame()

    if run_all or args.batting_only:
        bat_df = fetch_batting(args.start_year, args.end_year)
        _log_elapsed("FanGraphs batting", t0)

    if run_all or args.pitching_only:
        pit_df = fetch_pitching(args.start_year, args.end_year)
        _log_elapsed("FanGraphs pitching", t0)

    if run_all or args.plus_only:
        plus_df = fetch_pitcher_plus(2020, args.end_year)
        _log_elapsed("FanGraphs pitcher plus", t0)

    # Validate before upload (the verdict is enforced, not just printed)
    yr_range = (args.start_year, args.end_year)
    failed = []
    if len(bat_df) > 0:
        if not validate_dataframe(bat_df, "fg_batting", expected_years=yr_range,
                           required_cols=["player_id", "season", "wOBA", "OPS", "WAR"]):
            failed.append("fg_batting")
    if len(pit_df) > 0:
        if not validate_dataframe(pit_df, "fg_pitching", expected_years=yr_range,
                           required_cols=["player_id", "season", "ERA", "FIP", "WAR"]):
            failed.append("fg_pitching")
    if len(plus_df) > 0:
        if not validate_dataframe(plus_df, "fg_pitcher_plus",
                           expected_years=(max(2020, args.start_year), args.end_year),
                           required_cols=["player_id", "season", "Stuff+", "Location+"]):
            failed.append("fg_pitcher_plus")

    # Mark refusals before writing anything: if a write below raises, the
    # audit must still see which tables failed validation.
    for table in failed:
        mark_failed_validation(table)

    if not args.no_bq:
        if len(bat_df) > 0 and "fg_batting" not in failed:
            write_dataframe(bat_df, "fg_batting")
            if DATA_TARGET == "bq":
                validate_bq_table("fg_batting")
        if len(pit_df) > 0 and "fg_pitching" not in failed:
            write_dataframe(pit_df, "fg_pitching")
            if DATA_TARGET == "bq":
                validate_bq_table("fg_pitching")
        if len(plus_df) > 0 and "fg_pitcher_plus" not in failed:
            write_dataframe(plus_df, "fg_pitcher_plus")
            if DATA_TARGET == "bq":
                validate_bq_table("fg_pitcher_plus")

    _log_elapsed("FanGraphs total", t0)
    print("\nFanGraphs fetch complete.")
    # Exit non-zero only after the tables that passed were written, so
    # one bad table does not cost the week for the others.
    if failed:
        print(f"ERROR: {', '.join(failed)} failed validation (see the warnings "
              "above). Not written, so the previous copy stays published.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
