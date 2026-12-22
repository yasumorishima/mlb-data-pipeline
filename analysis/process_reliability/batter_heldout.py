# Batter held-out check behind dbt/README.md "Result vs process for batters"
# (constant 0.02768 / wOBA 0.02454 / xwOBA 0.02380 / both 0.02371, 509 pairs,
# 335 batters). The script that produced those figures was not kept. This one
# was written on 2026-12-22 from the README text, in the shape of
# pitcher_heldout.py: 100+ PA in the first season (the mart's population) and
# 300+ PA in the next one, for the fit and for the test. That pair of
# thresholds was picked by its counts (509 / 335), before any error was
# computed. Reads 'pproc.duckdb', a dbt DuckDB build, in the working directory;
# the build that reproduces the README is in PREREG_2026.md ("Gate").
# The test set is first season 2023 and 2024 only, so a later build does not
# add the 2025 -> 2026 pairs.
import duckdb
import numpy as np

c = duckdb.connect("pproc.duckdb", read_only=True)
d = c.sql("""
    select x.player_id pid, x.season s, y.pa pa2, x.woba, x.xwoba, x.sprint_speed spd, y.woba nwoba
    from main.mart_batter_season x
    join main.mart_batter_season y on y.player_id = x.player_id and y.season = x.season + 1
    where x.pa >= 100 and y.pa >= 300 and x.woba is not null and x.xwoba is not null
      and y.woba is not null and not y.is_partial and x.season <= 2024
    order by x.season, x.player_id""").df()
tr, te = d[d.s <= 2022], d[d.s >= 2023]
print(len(tr), len(te), sorted(int(s) for s in te.s.unique()), "batters", te.pid.nunique())


def errors(cols, tr=tr, te=te):
    X = np.c_[np.ones(len(tr)), tr[cols].values]
    r = np.sqrt(tr.pa2.values)
    b = np.linalg.lstsq(X * r[:, None], tr.nwoba.values * r, rcond=None)[0]
    return b, np.abs(np.c_[np.ones(len(te)), te[cols].values] @ b - te.nwoba.values)


w = te.pa2.values
E = {}
for name, cols in {"const": [], "woba": ["woba"], "xwoba": ["xwoba"], "both": ["woba", "xwoba"]}.items():
    b, E[name] = errors(cols)
    print(f"{name:12s} wMAE {np.average(E[name], weights=w):.5f}  coef {np.round(b, 3)}")
trs, tes = tr[tr.spd.notna()], te[te.spd.notna()]
b, e = errors(["woba", "xwoba", "spd"], trs, tes)
print(f"both+sprint  wMAE {np.average(e, weights=tes.pa2.values):.5f}  coef {np.round(b, 4)}  pairs {len(tes)}")

rng = np.random.default_rng(0)
pids = te.pid.values
up = np.unique(pids)
idx = {p: np.where(pids == p)[0] for p in up}
print("-- cluster bootstrap by batter")
for a, base in [("woba", "const"), ("xwoba", "woba"), ("both", "woba"), ("both", "xwoba")]:
    diff = E[a] - E[base]
    ds = []
    for _ in range(4000):
        i = np.concatenate([idx[p] for p in rng.choice(up, len(up))])
        ds.append(np.average(diff[i], weights=w[i]))
    lo, hi = np.quantile(ds, [.025, .975])
    print(f"{a}-{base}: {np.average(diff, weights=w):+.5f}  95% [{lo:+.5f},{hi:+.5f}]")
