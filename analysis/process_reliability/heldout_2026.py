"""Score the "result vs process" held-out claims of dbt/README.md on the pairs
2025 -> 2026. Rules: PREREG_2026.md (written before any 2026 value was read).

  python heldout_2026.py DB --rehearse   # first seasons 2023 and 2024 only -> dev_2026.json
  python heldout_2026.py DB --score      # first season 2025, once          -> results_2026.json

Same model and metric as pitcher_heldout.py / batter_heldout.py: weighted least
squares on pairs whose first season is 2015-2022, absolute error of next
season's ERA / wOBA, both weighted by next season's BF / PA.
--rehearse never selects a row of season 2026. --score refuses to run when the
result exists, when a frozen file or the database differs from its md5 in
PREREG_2026.md, or when the build does not give the rehearsal's numbers again.
"""
import hashlib
import json
import pathlib
import re
import sys

import duckdb
import numpy as np

HERE = pathlib.Path(__file__).resolve().parent
PREREG, DEV, OUT = HERE / "PREREG_2026.md", HERE / "dev_2026.json", HERE / "results_2026.json"
FROZEN = ["heldout_2026.py", "pitcher_heldout.py", "batter_heldout.py", "dev_2026.json"]
DRAWS, SEED = 10_000, 20261222

SQL = {
    "pitchers": """
        select x.player_id pid, x.season s, x.bf n1, y.bf w, x.era, x.fip, x.xera, x.k_minus_bb_rate kbb, y.era as target
        from main.mart_pitcher_season x join main.mart_pitcher_season y
          on y.player_id = x.player_id and y.season = x.season + 1
        where x.bf >= 100 and y.bf >= 100 and x.xera is not null and y.xera is not null
          and not y.is_partial and y.season <= {last}
        order by x.season, x.player_id""",
    "batters": """
        select x.player_id pid, x.season s, x.pa n1, y.pa w, x.woba, x.xwoba, x.sprint_speed spd, y.woba as target
        from main.mart_batter_season x join main.mart_batter_season y
          on y.player_id = x.player_id and y.season = x.season + 1
        where x.pa >= 100 and y.pa >= 300 and x.woba is not null and x.xwoba is not null
          and y.woba is not null and not y.is_partial and y.season <= {last}
        order by x.season, x.player_id""",
}
MODELS = {
    "pitchers": {"const": [], "era": ["era"], "fip": ["fip"], "xera": ["xera"], "kbb": ["kbb"]},
    "batters": {"const": [], "woba": ["woba"], "xwoba": ["xwoba"], "both": ["woba", "xwoba"],
                "both_sprint": ["woba", "xwoba", "spd"]},
}
PRIMARY = [("P1", "pitchers", "fip", "era"), ("P2", "pitchers", "xera", "era"), ("P3", "pitchers", "kbb", "era"),
           ("B1", "batters", "xwoba", "woba"), ("B2", "batters", "both", "woba")]
OTHER = {"pitchers": [("era", "const"), ("fip", "const"), ("xera", "const"), ("kbb", "const"),
                      ("fip", "xera"), ("kbb", "fip"), ("kbb", "xera")],
         "batters": [("woba", "const"), ("xwoba", "const"), ("both", "const"), ("both", "xwoba"),
                     ("both_sprint", "both")]}
BANDS = {"pitchers": [(100, 199), (200, 399), (400, 599), (600, 9999)],     # the README's bins,
         "batters": [(100, 199), (200, 399), (400, 599), (600, 9999)]}      # on the first season


def md5(p):
    return hashlib.md5(p.read_bytes()).hexdigest()


def fit(tr, cols):
    tr = tr.dropna(subset=cols)          # sprint speed only: a few training rows lack it
    X = np.c_[np.ones(len(tr)), tr[cols].values.astype(float)]
    r = np.sqrt(tr.w.values.astype(float))
    return np.linalg.lstsq(X * r[:, None], tr.target.values * r, rcond=None)[0]


def abs_error(b, te, cols):
    return np.abs(np.c_[np.ones(len(te)), te[cols].values.astype(float)] @ b - te.target.values)


def compare(diff, w, pid):
    """Weighted mean difference, 95 % interval and two-sided p (players resampled)."""
    _, g = np.unique(pid, return_inverse=True)
    num, den = np.bincount(g, diff * w), np.bincount(g, w)
    k = len(den)
    counts = np.random.default_rng(SEED).multinomial(k, np.full(k, 1 / k), size=DRAWS)
    d = counts @ num / (counts @ den)
    p = 2 * min((np.sum(d <= 0) + 1) / (DRAWS + 1), (np.sum(d >= 0) + 1) / (DRAWS + 1))
    lo, hi = np.quantile(d, [.025, .975])
    return {"diff": float(num.sum() / den.sum()), "lo": float(lo), "hi": float(hi), "p": float(min(p, 1))}


def holm(ps):
    order, out, worst = sorted(ps, key=ps.get), {}, 0.0
    for i, k in enumerate(order):
        worst = max(worst, min(1.0, (len(ps) - i) * ps[k]))
        out[k] = worst
    return out


def reading(diff, p_adj):
    return "indistinguishable" if p_adj >= 0.05 else ("better" if diff < 0 else "worse")


def evaluate(data, seasons):
    """Every number for the pairs whose first season is in `seasons`."""
    res = {"primary": {}}
    err = {}
    for role, d in data.items():
        tr, te = d[d.s <= 2022], d[d.s.isin(seasons)]
        assert int(tr.s.max()) <= 2022 and len(te) and not te.isna().any().any()
        w, pid = te.w.values.astype(float), te.pid.values
        E = {m: abs_error(fit(tr, c), te, c) for m, c in MODELS[role].items()}
        err[role] = (E, w, pid)
        bands = {}
        for lo, hi in BANDS[role]:
            k = ((te.n1 >= lo) & (te.n1 <= hi)).values
            row = {"pairs": int(k.sum())}
            for _, r, a, b in PRIMARY:
                if r == role and k.sum() >= 2:
                    row[f"{a}-{b}"] = compare((E[a] - E[b])[k], w[k], pid[k])
            bands[f"{lo}-{hi}" if hi < 9999 else f"{lo}+"] = row
        res[role] = {
            "train_pairs": len(tr), "pairs": len(te), "players": int(len(np.unique(pid))),
            "wmae": {m: float(np.average(e, weights=w)) for m, e in E.items()},
            "coef": {m: [float(v) for v in fit(tr, c)] for m, c in MODELS[role].items()},
            "other": {f"{a}-{b}": compare(E[a] - E[b], w, pid) for a, b in OTHER[role]},
            "bands": bands,
        }
    for key, role, a, b in PRIMARY:
        E, w, pid = err[role]
        res["primary"][key] = {"what": f"{role}: {a} - {b}", **compare(E[a] - E[b], w, pid)}
    adj = holm({k: v["p"] for k, v in res["primary"].items()})
    for k, v in res["primary"].items():
        v["p_holm"] = adj[k]
        v["reading"] = reading(v["diff"], adj[k])
    return res


def load(db, last):
    con = duckdb.connect(db, read_only=True)
    return {role: con.sql(q.format(last=last)).df() for role, q in SQL.items()}


def rehearse(db):
    data = load(db, 2025)
    assert all(d.s.max() == 2024 for d in data.values())
    return {"2023+2024": evaluate(data, [2023, 2024]), "2023": evaluate(data, [2023]),
            "2024": evaluate(data, [2024])}


def same(a, b, path=""):
    if isinstance(a, dict):
        assert a.keys() == b.keys(), path
        for k in a:
            same(a[k], b[k], f"{path}/{k}")
    elif isinstance(a, list):
        assert len(a) == len(b), path
        for i, (x, y) in enumerate(zip(a, b)):
            same(x, y, f"{path}/{i}")
    elif isinstance(a, float):
        assert abs(a - b) < 1e-9, f"{path}: {a} vs {b}"
    else:
        assert a == b, path


def check_frozen(db, prereg=PREREG):
    listed = dict((name, h) for h, name in re.findall(r"^([0-9a-f]{32})  (\S+)$", prereg.read_text(), re.M))
    for f in FROZEN:
        assert listed.get(f) == md5(HERE / f), f"{f} differs from the md5 in {prereg.name}"
    assert listed.get("pproc.duckdb") == md5(pathlib.Path(db)), "not the build named in the PREREG"


def main():
    db, mode = sys.argv[1], sys.argv[2]
    if mode == "--rehearse":
        DEV.write_text(json.dumps(rehearse(db), indent=1) + "\n")
        print("wrote", DEV.name)
    elif mode == "--score":
        assert not OUT.exists(), "already scored; this test runs once"
        check_frozen(db)
        same(json.loads(DEV.read_text()), rehearse(db))
        data = load(db, 2026)
        OUT.write_text(json.dumps(evaluate(data, [2025]), indent=1) + "\n")
        print("wrote", OUT.name)
    else:
        sys.exit("--rehearse or --score")


if __name__ == "__main__":
    main()
