"""
Fetch fielding and baserunning metrics from Baseball Savant.

Sources (superset of both projects):
  - Sprint speed (2015+)
  - Outs Above Average by position (2016+)
  - Catcher pop time + framing (2015+)

Tables produced:
  mlb_shared.sprint_speed
  mlb_shared.oaa
  mlb_shared.oaa_team
  mlb_shared.catcher

Usage:
  python scripts/fetch_fielding_running.py
  python scripts/fetch_fielding_running.py --sprint-only --no-bq
"""

from __future__ import annotations

import argparse
import io
import time
from pathlib import Path

import pandas as pd
import requests

from config import (
    mark_failed_validation,
    DATA_DIR,
    DATA_TARGET,
    END_SEASON,
    START_SEASON,
    fetch_with_retry,
    validate_bq_table,
    validate_dataframe,
    write_dataframe,
)

# Budget: fielding/running is one step within the 180-min job
BUDGET_MIN = 60


def _log_elapsed(label: str, start: float, budget_min: int = BUDGET_MIN):
    elapsed_min = (time.time() - start) / 60
    print(f"  [{label}] elapsed: {elapsed_min:.1f} min / {budget_min} min budget")
    if elapsed_min > budget_min * 0.8:
        print(f"  ⚠️ WARNING: {label} used {elapsed_min:.0f}/{budget_min} min "
              f"({elapsed_min / budget_min * 100:.0f}%) — timeout risk!")


MIN_YEAR_OAA = 2016
MIN_YEAR_SPRINT = 2015
MIN_YEAR_CATCHER = 2015

# Statcast abbreviations for team name mapping
TEAM_NAME_TO_ABBREV = {
    "Angels": "LAA", "Astros": "HOU", "Athletics": "OAK",
    "Blue Jays": "TOR", "Braves": "ATL", "Brewers": "MIL",
    "Cardinals": "STL", "Cubs": "CHC", "D-backs": "ARI",
    "Diamondbacks": "ARI", "Dodgers": "LAD", "Giants": "SF",
    "Guardians": "CLE", "Indians": "CLE", "Mariners": "SEA",
    "Marlins": "MIA", "Mets": "NYM", "Nationals": "WSH",
    "Orioles": "BAL", "Padres": "SD", "Phillies": "PHI",
    "Pirates": "PIT", "Rangers": "TEX", "Rays": "TB",
    "Red Sox": "BOS", "Reds": "CIN", "Rockies": "COL",
    "Royals": "KC", "Tigers": "DET", "Twins": "MIN",
    "White Sox": "CWS", "Yankees": "NYY",
}


def _ensure_player_id_int(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure player_id is int, drop rows without it."""
    if "player_id" in df.columns:
        df["player_id"] = pd.to_numeric(df["player_id"], errors="coerce")
        df = df.dropna(subset=["player_id"])
        df["player_id"] = df["player_id"].astype(int)
    return df


# =====================================================================
# Sprint speed
# =====================================================================
def fetch_sprint_speed(start=START_SEASON, end=END_SEASON) -> pd.DataFrame:
    from pybaseball import statcast_sprint_speed

    print(f"Sprint speed {max(start, MIN_YEAR_SPRINT)}-{end} ...")
    frames = []
    for year in range(max(start, MIN_YEAR_SPRINT), end + 1):
        try:
            df = fetch_with_retry(statcast_sprint_speed, year, min_opp=10)
            df["season"] = year
            frames.append(df)
            print(f"  [{year}] {len(df)} players")
            time.sleep(3)
        except Exception as e:
            print(f"  [{year}] skipped: {e}")

    if not frames:
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    combined = _ensure_player_id_int(combined)

    out = DATA_DIR / "sprint_speed.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows)")
    return combined


# =====================================================================
# OAA (by position + team aggregate)
# =====================================================================
OAA_POSITIONS = {3: "1B", 4: "2B", 5: "3B", 6: "SS", 7: "LF", 8: "CF", 9: "RF"}


def missing_oaa_positions(df: pd.DataFrame, start: int, end: int) -> list[str]:
    """Position-years absent from the OAA table, e.g. ["2023 SS"].

    fetch_oaa skips a position whose request keeps failing. The other six
    still give the season enough rows to pass validate_dataframe, so the
    hole has to be looked for by position. Every season from 2016 has
    qualified fielders at all seven.
    """
    if not {"season", "position"} <= set(df.columns):
        return ["season/position column"]
    have = set(zip(df["season"].astype(int), df["position"].astype(int)))
    return [f"{year} {name}"
            for year in range(max(start, MIN_YEAR_OAA), end + 1)
            for pos, name in OAA_POSITIONS.items() if (year, pos) not in have]


def fetch_oaa(start=START_SEASON, end=END_SEASON) -> pd.DataFrame:
    from pybaseball import statcast_outs_above_average

    print(f"OAA {max(start, MIN_YEAR_OAA)}-{end} ...")
    frames = []
    for year in range(max(start, MIN_YEAR_OAA), end + 1):
        for pos, pos_name in OAA_POSITIONS.items():
            try:
                df = fetch_with_retry(
                    statcast_outs_above_average, year, pos, min_att="q",
                )
                if "year" in df.columns:
                    df = df.rename(columns={"year": "season"})
                else:
                    df["season"] = year
                df["position"] = pos
                frames.append(df)
                print(f"  [{year}] {pos_name}: {len(df)} players")
                time.sleep(2)
            except Exception as e:
                print(f"  [{year}] {pos_name} skipped: {e}")

    if not frames:
        return pd.DataFrame()

    combined = pd.concat(frames, ignore_index=True)
    combined = _ensure_player_id_int(combined)

    out = DATA_DIR / "oaa.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows)")

    # Team aggregate
    team_oaa = _aggregate_team_oaa(combined)
    if len(team_oaa) > 0:
        team_out = DATA_DIR / "oaa_team.csv"
        team_oaa.to_csv(team_out, index=False)
        print(f"Saved: {team_out} ({len(team_oaa)} team-seasons)")

    return combined


def _aggregate_team_oaa(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate OAA by team + season."""
    oaa_col = next((c for c in ["outs_above_average", "oaa", "OAA"] if c in df.columns), None)
    team_col = next((c for c in ["display_team_name", "team", "team_name"] if c in df.columns), None)

    if oaa_col is None or team_col is None:
        return pd.DataFrame()

    df_filtered = df[df[team_col] != "---"].copy()
    team_oaa = df_filtered.groupby([team_col, "season"]).agg(
        total_oaa=(oaa_col, "sum"),
        avg_oaa=(oaa_col, "mean"),
        n_qualified_fielders=(oaa_col, "count"),
    ).reset_index()
    team_oaa = team_oaa.rename(columns={team_col: "team_name"})
    team_oaa["team_abbrev"] = team_oaa["team_name"].map(TEAM_NAME_TO_ABBREV)
    return team_oaa


# =====================================================================
# Catcher
# =====================================================================
FRAMING_URL = ("https://baseballsavant.mlb.com/leaderboard/catcher-framing"
               "?type=catcher&seasonStart={y}&seasonEnd={y}&team=&min=q&csv=true")
FRAMING_ZONES = (11, 12, 13, 14, 16, 17, 18, 19)


def parse_framing_csv(text: str, year: int) -> pd.DataFrame:
    """Savant's current framing CSV under the column names of the old one.

    Rates arrive as fractions and are stored in percent, as before.
    ``pitches`` (all pitches received) is not the old ``n_called_pitches``
    (called pitches in the shadow zone), so it gets its own column.
    """
    if not text.lstrip("\ufeff").startswith('"id"'):
        raise ValueError("not the framing CSV")
    raw = pd.read_csv(io.StringIO(text.lstrip("\ufeff")))
    if raw.empty:
        raise ValueError("no catchers")
    if raw["rv_tot"].isna().all():
        raise ValueError("no framing runs")
    names = raw["name"].str.split(",", n=1, expand=True)
    out = pd.DataFrame({
        "last_name": names[0].str.strip(), "first_name": names[1].str.strip(),
        "player_id": raw["id"], "year": year, "n_pitches": raw["pitches"],
        "runs_extra_strikes": raw["rv_tot"].round(1),
        "strike_rate": (raw["pct_tot"] * 100).round(1),
    })
    for z in FRAMING_ZONES:
        out[f"strike_rate_{z}"] = (raw[f"pct_{z}"] * 100).round(1)
    return out


def fetch_framing(year: int) -> pd.DataFrame:
    """Up to 2017 through pybaseball; its URL returns a web page from 2018 on.
    The current address has no runs before 2018, so both are needed."""
    if year < 2018:
        from pybaseball import statcast_catcher_framing
        return statcast_catcher_framing(year, min_called_p="q")
    res = requests.get(FRAMING_URL.format(y=year), timeout=60)
    res.raise_for_status()
    return parse_framing_csv(res.content.decode("utf-8"), year)


def _same_framing(a: pd.DataFrame, b: pd.DataFrame) -> bool:
    """Savant ignores parameters it does not know and answers with another season."""
    cols = ["player_id", "runs_extra_strikes", "strike_rate"]
    if not (set(cols) <= set(a) and set(cols) <= set(b)):
        return False
    return a[cols].reset_index(drop=True).equals(b[cols].reset_index(drop=True))


def fetch_catcher(start=START_SEASON, end=END_SEASON) -> pd.DataFrame:
    from pybaseball import statcast_catcher_poptime

    print(f"Catcher stats {max(start, MIN_YEAR_CATCHER)}-{end} ...")
    poptime_frames = []
    framing_frames = []
    framing_missing = []

    for year in range(max(start, MIN_YEAR_CATCHER), end + 1):
        # Pop time (primary)
        try:
            pt = fetch_with_retry(statcast_catcher_poptime, year, min_2b_att=5)
            pt["season"] = year
            if "entity_id" in pt.columns and "player_id" not in pt.columns:
                pt = pt.rename(columns={"entity_id": "player_id"})
            poptime_frames.append(pt)
            print(f"  [{year}] pop time: {len(pt)} catchers")
        except Exception as e:
            print(f"  [{year}] pop time skipped: {e}")
        time.sleep(2)

        # Framing (best-effort)
        try:
            fr = fetch_with_retry(fetch_framing, year)
            if any(_same_framing(fr, f) for f in framing_frames):
                raise ValueError("same table as another season (year ignored?)")
            fr["season"] = year
            framing_frames.append(fr)
            print(f"  [{year}] framing: {len(fr)} catchers")
        except Exception as e:
            print(f"  [{year}] framing skipped: {type(e).__name__}: {e}")
            framing_missing.append(year)
        time.sleep(2)

    if framing_missing:
        print("  WARNING: no framing (fr_* columns stay empty) for "
              f"{', '.join(map(str, framing_missing))}")

    # Merge
    poptime_df = pd.concat(poptime_frames, ignore_index=True) if poptime_frames else pd.DataFrame()
    framing_df = pd.concat(framing_frames, ignore_index=True) if framing_frames else pd.DataFrame()

    if len(poptime_df) > 0:
        poptime_df = _ensure_player_id_int(poptime_df)
    if len(framing_df) > 0:
        framing_df = _ensure_player_id_int(framing_df)

    if len(poptime_df) > 0 and len(framing_df) > 0:
        fr_rename = {c: f"fr_{c}" for c in framing_df.columns if c not in ("player_id", "season")}
        framing_df = framing_df.rename(columns=fr_rename)
        combined = poptime_df.merge(framing_df, on=["player_id", "season"], how="outer")
    elif len(poptime_df) > 0:
        combined = poptime_df
    elif len(framing_df) > 0:
        combined = framing_df
    else:
        return pd.DataFrame()

    out = DATA_DIR / "catcher.csv"
    combined.to_csv(out, index=False)
    print(f"Saved: {out} ({len(combined):,} rows)")
    return combined


# =====================================================================
# BQ upload
# =====================================================================
def write_all_tables(skip=frozenset(), only=None):
    """Write all fielding/running tables to the configured target (BQ or Parquet).

    Tables named in ``skip`` failed validation and are not written. When
    ``only`` is given, tables outside it are not written either: with an
    ``--*-only`` flag an older CSV of another table can still sit in
    DATA_DIR, and this run never validated it.
    """
    table_map = {
        "sprint_speed.csv": "sprint_speed",
        "oaa.csv": "oaa",
        "oaa_team.csv": "oaa_team",
        "catcher.csv": "catcher",
    }
    for csv_name, table_name in table_map.items():
        if table_name in skip:
            print(f"  SKIP: {table_name} failed validation")
            continue
        if only is not None and table_name not in only:
            continue
        path = DATA_DIR / csv_name
        if not path.exists():
            continue
        df = pd.read_csv(path)
        if df.empty:
            continue
        write_dataframe(df, table_name)


# =====================================================================
# Main
# =====================================================================
def main():
    parser = argparse.ArgumentParser(description="Fetch fielding/running -> CSV + BQ")
    parser.add_argument("--start-year", type=int, default=START_SEASON)
    parser.add_argument("--end-year", type=int, default=END_SEASON)
    parser.add_argument("--no-bq", action="store_true")
    parser.add_argument("--sprint-only", action="store_true")
    parser.add_argument("--oaa-only", action="store_true")
    parser.add_argument("--catcher-only", action="store_true")
    args = parser.parse_args()

    run_all = not (args.sprint_only or args.oaa_only or args.catcher_only)

    t0 = time.time()
    if run_all or args.sprint_only:
        fetch_sprint_speed(args.start_year, args.end_year)
        _log_elapsed("sprint_speed", t0)
    if run_all or args.oaa_only:
        fetch_oaa(args.start_year, args.end_year)
        _log_elapsed("oaa", t0)
    if run_all or args.catcher_only:
        fetch_catcher(args.start_year, args.end_year)
        _log_elapsed("catcher", t0)

    # Validate before upload (a bare validate_dataframe call ignores its
    # verdict and publishes the table anyway)
    yr_range = (args.start_year, args.end_year)
    failed = []
    checked = set()
    if run_all or args.sprint_only:
        sprint_csv = DATA_DIR / "sprint_speed.csv"
        if sprint_csv.exists():
            _df = pd.read_csv(sprint_csv)
            checked.add("sprint_speed")
            if not validate_dataframe(_df, "sprint_speed",
                               expected_years=(max(2015, yr_range[0]), yr_range[1]),
                               required_cols=["player_id", "season", "sprint_speed"]):
                failed.append("sprint_speed")
    if run_all or args.oaa_only:
        oaa_csv = DATA_DIR / "oaa.csv"
        if oaa_csv.exists():
            _df = pd.read_csv(oaa_csv)
            checked.add("oaa")
            if not validate_dataframe(_df, "oaa",
                               expected_years=(max(2016, yr_range[0]), yr_range[1]),
                               required_cols=["player_id", "season"]):
                failed.append("oaa")
            holes = missing_oaa_positions(_df, *yr_range)
            if holes:
                # The team totals are summed from the same rows, so they are
                # short by the same positions.
                print(f"  ❌ oaa: no rows for {', '.join(holes)}")
                failed.extend(t for t in ("oaa", "oaa_team") if t not in failed)
        team_csv = DATA_DIR / "oaa_team.csv"
        if team_csv.exists():
            _df = pd.read_csv(team_csv)
            checked.add("oaa_team")
            if not validate_dataframe(_df, "oaa_team",
                               expected_years=(max(2016, yr_range[0]), yr_range[1]),
                               required_cols=["team_name", "season", "total_oaa"]):
                if "oaa_team" not in failed:
                    failed.append("oaa_team")
    if run_all or args.catcher_only:
        catch_csv = DATA_DIR / "catcher.csv"
        if catch_csv.exists():
            _df = pd.read_csv(catch_csv)
            checked.add("catcher")
            if not validate_dataframe(_df, "catcher",
                               expected_years=(max(2015, yr_range[0]), yr_range[1]),
                               required_cols=["player_id", "season"]):
                failed.append("catcher")

    # Mark refusals before writing anything: if a write below raises, the
    # audit must still see which tables failed validation.
    for table in failed:
        mark_failed_validation(table)

    if not args.no_bq:
        write_all_tables(skip=set(failed), only=checked)
        if DATA_TARGET == "bq":
            for tn in ["sprint_speed", "oaa", "oaa_team", "catcher"]:
                try:
                    validate_bq_table(tn)
                except Exception as e:
                    print(f"  validate_bq_table({tn}) failed: {type(e).__name__}: {e}")

    _log_elapsed("fielding/running total", t0)
    print("\nFielding/running fetch complete.")
    # Exit non-zero only after the tables that passed were written, so
    # one bad table does not cost the week for the others.
    if failed:
        print(f"ERROR: {', '.join(failed)} failed validation (see the warnings "
              "above). Not written, so the previous copy stays published.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
