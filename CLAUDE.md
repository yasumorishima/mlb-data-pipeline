# CLAUDE.md — mlb-data-pipeline

Working rules for Claude Code (cloud or local). This file is the source of truth for this project; the owner's local notes are not visible to cloud sessions.

## Session protocol (cloud)
The owner starts a session with just 「続き」/「つづきから」.
1. Read this file first, then check the health of the two workflows (Next task 0) before anything else.
2. Before ending, record what you did and what comes next **in this file** (update "Next tasks" and add a dated line to "Progress log"). This file is the only memory that survives between cloud sessions.
3. Cloud can push only its session branch: open a PR to `master` and merge it yourself (own repo) so the next session sees the update. Report the merged commit. A PR touching `dbt/**` runs `dbt Marts` (build + tests, no publish); read its result before merging. Merging to `master` with `dbt/**` changes **publishes marts to Hugging Face and rebuilds BigQuery** — only merge what passed.
4. Write replies to the owner in Japanese (です/ます). Do not claim anything you did not run in this session. IDs, shas and run ids come from a tool result in this session, never from memory.

## Progress log
Entries 2026-10-23 to 2026-12-07 are in `docs/claude-md-history.md`「2026-12-17 に移動」. Add new dated lines below. What still applies from them:
- `.github/scripts/ci_report.py` is the same file in mlb-bat-tracking-dashboard, baseball-mlops, mlb-win-probability, npb-prediction, wbc-scouting, mlb-data-pipeline; change all copies together. It runs as the last job `report` of `weekly_refresh.yml` and `dbt_marts.yml` and only reads results (the audit order and every existing step are unchanged). **When an `[自動]` issue says 放置でよい, nothing is needed; otherwise read the run.** Seen working on a runner on 2026-12-14 (issue #66).
- README figures: `docs/make_readme_figs.py` draws `docs/images/readme_flow_ja.png` and `docs/images/readme_steals_ja.gif` (from a pinned HF revision; asserts batting PA = pitching BF).
- The exit-134 fix (`pa.BufferReader` + `_exit` in `check_outputs.py`) and the `dbt-core-experimental-parser==2.0.8` pin are described in Next task 0; the full measurements are in the history file.
- 2026-12-17 (cloud): CLAUDE.md's dated lines moved to `docs/claude-md-history.md` (PR #68, as in the other repos). Health check: Weekly Data Refresh 2026-12-14 (`49318462041`) green, audit step success, so the exit-134 fix held on the runner. dbt Marts (`49321042142`) red: `assert_fip_matches_statsapi` FAIL 3 (Chapman 547973, Holderman 670059, Bednar 670280, all 2024 PIT; reproduced in cloud on HF revision `3d0f730c851c7e7a26b29a6101e476130a20fadf`). Cause: that refresh's Stats API fetch returned different 2024 counting stats for 6 pitchers and 16 batters (PIT / MIL; e.g. Chapman IP 61.2 → 61.1, K 98 → 97) while the sabermetrics `fip` kept the old figures; the counting stats are the only finished-season changes vs the 2026-12-07 revision `7b66f11d…`. Bulk `stats=season` for 2024 fetched three times from cloud on 2026-12-17 returns the 12-07 values for all 22, so the 12-14 values look like a temporary state of the API. The test blocked the marts as designed (marts stay at the 12-07 build); the raw `statsapi_*` on HF carry the 12-14 values until the next refresh refetches them. Issue #66 was labelled "unknown" because newer `gh` refuses to print a log with colour codes: `ci_report.py` (all 6 copies) now retries with `--allow-escape-sequences`, strips colour codes, calls a dbt `FAIL n` line a test failure and quotes the failing test (2 tests, 5 planted defects caught). `tests/test_fetch_validation.py` failed 10 tests when run in one pytest process with another test file (config read `MLB_PARQUET_ROOT` at first import); `_reset` now sets `config.PARQUET_ROOT` (135 passed together; CI runs each file alone and was not affected).
- 2026-12-22 (cloud): health check green: Weekly Data Refresh `50745694652` and dbt Marts `50747268542` (build, bigquery, report) on 2026-12-21; issue #66 closed by the report job; every finished-season counting stat on HF `97fd997f6b4987cabc121062e55c8b6d948c3435` equals the 12-07 revision again (0 changed rows, pitching and batting). Next task 1 done: gate passed for pitchers (as recorded) and batters (script rewritten as `batter_heldout.py`; the README figures come from code `3e66f56`, HF `db8224fa`, before the 09-27 refresh), PREREG merged as `959a008` after an Opus review (no blocking finding, 6 points applied), scored once: FIP − ERA −0.012 (−0.036 to +0.011), xERA − ERA −0.019 (−0.044 to +0.005), K-BB% − ERA +0.002 (−0.033 to +0.037), xwOBA − wOBA −0.00036 (−0.00145 to +0.00070), both − wOBA −0.00036 (−0.00115 to +0.00042): five times indistinguishable, as one season's resolution made likely. `RESULTS_2026.md` and the added items in dbt/README.md are written by `report_2026.py` (`--check` compares).
- 2026-12-22 (cloud): Next task 5 done: `assert_oaa_integers_not_rounded` fails when `oaa`, `fielding_runs_prevented` or `success_rate_diff` has a decimal. The third was a second hole found on the way: DuckDB casts the text '4.5' to 5 without an error, so the staging comment "a change of format fails the build" was wrong (corrected). Planted on HF `97fd997f…`: 0.4 added to one oaa, −0.5 to one fielding_runs_prevented, '4.5%' → FAIL 1 each; the clean table and whole numbers stored as float pass; full build PASS=126 WARN=1 (cloud). Next: task 4 (orchestrator measurement) has no date; task 2 (FanGraphs) is due before 2027-03-31.
- 2026-12-22 (cloud): health check: no new scheduled run since 12-21, no open issue. Next task 4 done (`docs/orchestrator.md`, criteria written before classifying: not adopted). Found on the way: FanGraphs' failure changed on 2026-11-02 from 403 to pages without a table (0 rows; reproduced in cloud with pybaseball 2.2.7), while the audit kept printing the fixed text "403". Corrected `_FG_REASON`, the card, README, history and workflow comments; `fetch_fangraphs.py` now logs `skipped: 0 rows` instead of "Saved (0 rows)" (1 test, fails on the old behaviour; 136 tests pass); `RECHECK_AFTER` moved to 2027-06-30. The local `gh` in this container has no `--allow-escape-sequences`: with `2>/dev/null` a log silently comes back empty. Next by date: the 2027 pre-registrations (before opening day).
- 2026-12-22 (cloud, owner: 「求人とかどうでもいいチェックリスト、なんなの？見直せば？」): the job-posting wording removed from Next tasks (it came with the first CLAUDE.md, `a7aabbc`; no other repo in this session has it), finished tasks moved to Done, remaining tasks renumbered (task numbers in older log lines are the old ones).
- 2026-12-23 (cloud): a job stopped by its time limit counts as "cancelled" on GitHub, and `ci_report.py` said nothing about it (seen on wbc-scouting Pages run `51242865123`: the runner's font download ran at 26 kB/s, 14 min, limit 20 min; the site stayed on the old version). All 6 copies now read the job's annotations (`checks: read` in the `report` job) and open 対応が必要（時間切れ）; a run stopped by hand stays silent. 3 tests added (16 pass), 4 planted defects caught; dry run on that real run gives the right title.

## What this is
- `scripts/fetch_*.py` + `.github/workflows/weekly_refresh.yml`: weekly (Mon 01:00 UTC) fetch from Baseball Savant (via `savant-extras`), the MLB Stats API and (frozen) FanGraphs → Parquet → public HF dataset [`yasumorishima/mlb-stats`](https://huggingface.co/datasets/yasumorishima/mlb-stats) (the canonical store; ~19 MB raw + ~2 MB marts). `scripts/check_outputs.py` audits every table; only tables that pass are uploaded.
- `dbt/`: dbt-core + DuckDB marts (contracts enforced on every mart), built by `.github/workflows/dbt_marts.yml` after each refresh and on `dbt/**` changes; published to HF `marts/`; the same SQL is built on a free BigQuery sandbox (`mlb-marts-sandbox`, no billing account) via keyless WIF; `models/bi/` feeds Looker Studio (live, from BigQuery) and Tableau Public (CSV snapshot).
- `analysis/` and `forecast/`: pre-registered decision tests (`PREREG.md` → frozen code md5 → `RESULTS.md`).

## Non-negotiable discipline
1. **Free only.** No paid DWH, BI, LLM API or hosting; nothing that moves to billing automatically. The BigQuery project must stay without a billing account. Never write "it would only cost a few dollars" as an option.
2. **Never publish a table that failed validation.** Keep the order: fetch (each step `!cancelled()`) → audit (`continue-on-error`) → upload only `ok_tables.txt` → a final step turns the run red. Do not make a fetch step `continue-on-error` to get green, do not widen `KNOWN_UNREACHABLE`, do not use `allow_lost_seasons` / `allow_statsapi_shrink` without a measured reason written in the PR.
3. **Contracts stay enforced** on every mart; a type change goes through the contract, not around it. Every new mart gets an independent recomputation test (see `dbt/tests/assert_*_recomputed.sql`) and must pass on both DuckDB and BigQuery.
4. **Pre-register, then run once.** Definitions, thresholds, frozen md5s and the test revision go into `PREREG.md` (and `Amendments`) **before** any outcome is read. Never change frozen code (`analysis/*/pairs.py`, `forecast/team_wins/*.py`, `pred_2026.csv` …) after a result is seen. Readings use the registered words only ("better / worse / indistinguishable"); "indistinguishable" is not "no difference".
5. **Tests must be able to fail.** For every gate or test you add, plant the defect it should catch and show it fails; pin every query parameter, not just the year (Savant silently ignores unknown parameters and returns the current season).
6. Review claims (yours, a sub-agent's, CodeRabbit's) are checked against the code/data before being accepted. Report nulls as facts. No "ceiling / exhausted" framing.
7. No secrets in code, logs or commits (public repo). GCP project id / WIF provider path already in the workflow are public and fine.

## Evaluation practice (評価の作法, 2026-11 addition)
Lessons taken from Anthropic, "Building strong safety evaluations" (2026-11-13), kept only where they change what the next evaluation here does; rules above that already cover a point are not repeated.
- **State the resolution before registering.** Write the interval half-width expected from the old held-out run (2023 → 2024 / 2024 → 2025 pairs) and the smallest difference that could be read; a null is reported with that number.
- **Several metrics = several comparisons.** When process_reliability reads more than one metric (era / fip / xera / kbb vs const) as a decision, the PREREG declares the correction (e.g. Holm) or names one primary comparison.
- **Report every slice, changed or not:** BF / PA band and pitchers / batters, in one table, including slices where nothing moved.
- **Write the construct before data** and check that a do-nothing arm (constant / last season) cannot score well on the metric.
- **A surprising number is a harness suspect first:** re-run the gate (old numbers reproduced) before any reading.

## Next tasks (in order)
A task belongs here only if it makes the data, the checks or the analysis better. No tool is added, and no task listed, to fill a checklist of technologies (owner, 2026-12-22).
0. **Every session: health check.** Latest `Weekly Data Refresh` and `dbt Marts` on `master` (GitHub MCP: list workflow runs). If red, read the failed step's log, find the cause, fix by PR. (Since 2026-12-07 a red run also opens an issue `[自動] <workflow>: …` with a first verdict; 放置でよい = a temporary failure that the next scheduled run redoes. The health check still reads the runs.) Off-season, a green run that uploads unchanged tables is normal. The exit-134 abort (2026-10-26, 2026-12-07) was a pyarrow teardown race, fixed 2026-12-07 (`pa.BufferReader` + `_exit` in `check_outputs.py`); confirmed on 2026-12-14 (audit step success, `dbt Marts` ran). The 2026-12-14 `dbt Marts` red (the Stats API's temporary 2024 values, see Progress log) was gone on 2026-12-21 and issue #66 closed itself. If `assert_fip_matches_statsapi` fails again, re-fetch 2024 from the Stats API and compare before touching the test; never add ids to its exclusion list without that measurement. If it still aborts, read the step log first; never make the audit step lenient. `dbt-core-experimental-parser` is pinned to 2.0.8 (2026-11-09); its install needs github.com release downloads from the runner.
1. **Before 2027-06-30: FanGraphs exemption expires** (`RECHECK_AFTER` in `scripts/check_outputs.py`; after it every refresh goes red for `fg_*`). Re-measured 2026-12-22: the cause is no longer only a 403. Since 2026-11-02 the page pybaseball 2.2.7 reads redirects to a new page without its table, so the runner gets 0 rows (`docs/history.md`). To re-measure, read the latest `Fetch FanGraphs` step log (`skipped: …` lines) and check whether a newer pybaseball reads the new page; then lift the entry or move the date with the new measurement in `_FG_REASON`. Do not fetch FanGraphs with a browser User-Agent. Replacement data already exists: `statsapi_batting` / `statsapi_pitching`.
2. **Before MLB 2027 opening day: the 2027 team-wins test and a 2026 → 2027 round of `analysis/decision_pairs*`.** `forecast/team_wins/` 2026 result was indistinguishable from all floors; known gaps were rookies/imports without projections (AAA via Savant `minors=true&hfLevel=AAA` — without both parameters Savant silently returns MLB data) and opening-day roster status (IL/optioned). Any change goes into a **new** `PREREG_2027.md` frozen and merged before the first 2027 game (get the date from `statsapi.mlb.com/api/v1/seasons/2027?sportId=1`); the 2026 files are not edited. The decision-pairs round follows its 2026 PREREG with 2026 → 2027 pairs, also frozen before the first 2027 game.

## Done (do not redo; for context)
- `analysis/process_reliability` on 2025 → 2026 (2026-12-22, `PREREG_2026.md`, `RESULTS_2026.md`): all five comparisons indistinguishable. `heldout_2026.py --score` refuses a second run; never delete `results_2026.json` to re-score. Do not edit the files its md5 list names.
- Orchestrator (2026-12-22, `docs/orchestrator.md`): measured, not adopted; the file lists what would reopen it.
- Decimals in raw `oaa` (2026-12-22): caught by `dbt/tests/assert_oaa_integers_not_rounded.sql`.
- `analysis/decision_pairs` (pitchers, 2025 → 2026): 4 rules indistinguishable from ERA. `analysis/decision_pairs_batters`: xwOBA and blend better than wOBA, wRC+ indistinguishable. `forecast/team_wins` 2026: indistinguishable from all three floors. All have RESULTS.md and published write-ups.
- The ABS 2027 frozen prediction lives in the separate `kaggle-datasets` repo (scored after the 2027 season), not here.

## Owner-only / outside this repo (cloud cannot do these)
- `weekly_refresh.yml` is schedule + `workflow_dispatch` only; cloud cannot dispatch (403). For an on-demand refresh, ask the owner, or (with the owner's OK) add a push-triggered request-file path in a reviewed PR.
- Tableau Public sheets are CSV snapshots uploaded through a browser; Looker Studio edits; Kaggle column descriptions; GitHub Projects board (`users/yasumorishima/projects/3`, needs `project` scope) — owner's environment.
- Blog posts are not a next task here.

## Compute and data access
- `dbt build` runs inside the cloud container: `pip install -r dbt/requirements.txt` (dbt-core 1.12.5 / dbt-duckdb 1.11.0 / duckdb 1.5.5, pinned on purpose), then from `dbt/`: `dbt build --profiles-dir . --vars '{raw_base: "https://huggingface.co/datasets/yasumorishima/mlb-stats/resolve/<sha>"}'` with `<sha>` from `https://huggingface.co/api/datasets/yasumorishima/mlb-stats/revision/main`. ~1 min, reads ~20 MB. The DuckDB file lands in `dbt/target/` (gitignored); do not commit it. `.gitignore` also ignores `*.csv` / `*.parquet`, so a frozen prediction or small result table has to be added with `git add -f` (that is how `forecast/team_wins/*.csv|parquet` got in); never commit raw data. Do not build the `bigquery` target from cloud (no credentials; CI does it via WIF).
- Network needed: `huggingface.co`, **`us.aws.cdn.hf.co`** (parquet `resolve/` URLs 302 there, measured 2026-10-23), **`extensions.duckdb.org`** (DuckDB downloads `httpfs`/`parquet` on first use; the profile loads both), `statsapi.mlb.com`, `baseballsavant.mlb.com`, PyPI. FanGraphs is not needed.
- Secrets (names only, GHA): `HF_TOKEN` (HF write), `DISCORD_WEBHOOK_URL`. BigQuery uses no secret (WIF; provider accepts only `dbt_marts.yml` on `master`).
- BigQuery sandbox storage is 10 GiB for the life of the project and deleting does not give it back; `load_raw_bigquery.py` skips an already-loaded revision — keep it that way.

## Credits (keep in README)
Baseball Savant / MLB Stats API (Copyright MLB Advanced Media, L.P., terms <http://gdx.mlb.com/components/copyright.txt>), FanGraphs (frozen 2026-04 snapshot), pybaseball, savant-extras.

## 一時ファイルの置き方（2026-12-20）

- 一時ファイル（確認用スクリプト・画面写真・ログ・PR の本文の下書き）はリポジトリに置かず、セッションの一時フォルダ（クラウドは scratchpad、ローカルは決めた作業用フォルダ）に置く。
- 一時フォルダの直下にはファイルを置かない。`tasks/<作業名>/` を作り、その中だけに置く。何度も使う道具は `bin/`、終わった作業は `archive/` に移す。
- 一時フォルダの `README.md` にこの決まりを書いておき、作業の前に読む。

## 確認の量とレビュー（2026-12-23）

- このリポジトリに別の決まりがあるときは、そちらを優先する。
- 変えた所のテストを 1 回、最後に全体を 1 回。通ったテストの走らせ直しや、頼まれていない新旧の速度比較はしない。再現しにくいバグ、DB の移行、本番・認証が絡む変更、研究の測定は、必要なだけ確かめる。
- レビュー（サブエージェント・ほかのセッション・CodeRabbit）の意見は、実コード・実データで確かめてから採るか決める。反対されただけで止まらない。
- 人に見せる図・ページ・動画は、作っていないサブエージェントに厳しく見てもらって直す（最大 2 回）。渡すときに、弱い所と確かめられなかった所を書く。

## 頼み方と確かめ方（2026-12-24）

- このリポジトリに別の決まりがあるときは、そちらを優先する。凍結した研究のコードや事前登録の手順は変えない。
- サブエージェントや定期実行に頼むときは、結果・範囲・根拠にするデータ・終わりの条件を書く。細かい手順は、外すと壊れるものだけ書く。
- 画面やアプリを変えたら、テストだけで済ませず、実際に動かして結果を見る。起動や確認に手間がかかるなら、動かして確かめた手順・操作の流れ・合格の条件・証拠の出し方を `.claude/skills/verify/SKILL.md` に残す（鍵や個人情報は書かない）。
- 速さや大きさを直すときは、先に数値の目標を決め、測って直すのを繰り返す。
- 判断を誤ったら、何を知っていれば正しくできたかを考え、このリポジトリの文書に足す。
