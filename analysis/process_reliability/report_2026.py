"""Write RESULTS_2026.md and the 2025 -> 2026 items of dbt/README.md from
results_2026.json and dev_2026.json. No number is typed by hand.

  python report_2026.py [--check]     # --check: fail if the files differ
"""
import hashlib
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
README = HERE.parents[1] / "dbt" / "README.md"
RAW = (HERE / "results_2026.json").read_bytes()
R = json.loads(RAW)
OLD = json.loads((HERE / "dev_2026.json").read_text())["2023+2024"]
NAME = {"const": "constant", "era": "last ERA", "fip": "FIP", "xera": "xERA", "kbb": "K-BB%", "woba": "last wOBA",
        "xwoba": "last xwOBA", "both": "wOBA + xwOBA", "both_sprint": "wOBA + xwOBA + sprint speed"}
DIG = {"pitchers": 3, "batters": 5}


def role_of(key):
    return "pitchers" if key[0] == "P" else "batters"


def models(v):
    return v["what"].split(": ")[1].split(" - ")


def f(x, role):
    return f"{x:+.{DIG[role]}f}"


def ci(v, role):
    return f"{f(v['lo'], role)} to {f(v['hi'], role)}"


def results():
    out = ["# Results: the \"result vs process\" claims on 2025 -> 2026", "",
           "Rules: `PREREG_2026.md` (merged as `959a008` before the run). Scored once in the",
           "cloud on 2026-12-22. Written by `report_2026.py` from `results_2026.json` (md5",
           f"`{hashlib.md5(RAW).hexdigest()}`).", "", "## Primary comparisons", "",
           "Difference in weighted mean absolute error of next season's ERA / wOBA; below 0",
           "means the first number predicted better. Intervals are not corrected; the",
           "reading uses the Holm-corrected p.", "",
           "| key | comparison | 2025 -> 2026 | 95 % interval | Holm p | reading | 2023 and 2024 pairs, same build |",
           "| --- | --- | ---: | ---: | ---: | --- | ---: |"]
    for k, v in R["primary"].items():
        r, (a, b) = role_of(k), models(v)
        out.append(f"| {k} | {NAME[a]} - {NAME[b]} | {f(v['diff'], r)} | {ci(v, r)} | {v['p_holm']:.2f} "
                   f"| {v['reading']} | {f(OLD['primary'][k]['diff'], r)} |")
    n = {}
    for v in R["primary"].values():
        n[v["reading"]] = n.get(v["reading"], 0) + 1
    out += ["", "Readings: " + ", ".join(f"{c} {k}" for k, c in n.items()) + " of five.", "",
            "\"Indistinguishable\" is not \"no difference\". The registration said before the run",
            "that effects of the README's size are at or below what one season can show, so",
            "this neither confirms nor overturns the README claims.", ""]
    inside = [k for k, v in R["primary"].items() if v["lo"] <= OLD["primary"][k]["diff"] <= v["hi"]]
    outside = [k for k in R["primary"] if k not in inside]
    out += [f"The README's estimate lies inside this season's interval for {', '.join(inside) or 'none'}"
            + (f" and outside it for {', '.join(outside)}" if outside else "") + ".",
            "That is a description, not a registered test: the README's estimate has its own",
            "interval.", "", "## Error of every model (descriptive)", ""]
    for r in ("pitchers", "batters"):
        out += [f"{r.capitalize()}: {R[r]['pairs']} pairs, fitted on {R[r]['train_pairs']:,}.", "",
                "| model | 2025 -> 2026 | 2023 and 2024 pairs |", "| --- | ---: | ---: |"]
        out += [f"| {NAME[m]} | {e:.{DIG[r]}f} | {OLD[r]['wmae'][m]:.{DIG[r]}f} |" for m, e in R[r]["wmae"].items()]
        out += ["", "| other comparison | difference | 95 % interval |", "| --- | ---: | ---: |"]
        for k, v in R[r]["other"].items():
            a, b = k.split("-")
            out.append(f"| {NAME[a]} - {NAME[b]} | {f(v['diff'], r)} | {ci(v, r)} |")
        out.append("")
    out += ["## By first-season sample size (descriptive)", "",
            "Twenty cells and no correction, so an interval that excludes 0 here is not a finding.", ""]
    for r, unit in (("pitchers", "BF"), ("batters", "PA")):
        cols = ["-".join(models(v)) for k, v in R["primary"].items() if role_of(k) == r]
        out += [f"| {unit} in 2025 | pairs | " + " | ".join(" - ".join(NAME[x] for x in c.split("-")) for c in cols) + " |",
                "| --- | ---: |" + " ---: |" * len(cols)]
        for band, row in R[r]["bands"].items():
            out.append(f"| {band} | {row['pairs']} | "
                       + " | ".join(f"{f(row[c]['diff'], r)} ({ci(row[c], r)})" for c in cols) + " |")
        out.append("")
    return "\n".join(out).rstrip() + "\n"


def item(role):
    unit = "ERA" if role == "pitchers" else "wOBA"
    parts = []
    for k, v in R["primary"].items():
        if role_of(k) == role:
            a, b = models(v)
            parts.append(f"{NAME[a]} minus {NAME[b]} {f(v['diff'], role)} ({ci(v, role)}): {v['reading']}")
    w = R[role]["wmae"]
    return (f"- The same fits on the next season's pairs, 2025 to 2026 ({R[role]['pairs']} pairs, registered\n"
            f"  before the run, scored once on 2026-12-22): MAE of next season's {unit} "
            + ", ".join(f"{NAME[m]} {e:.{DIG[role]}f}" for m, e in w.items() if m != "both_sprint") + ".\n  "
            + ";\n  ".join(parts) + ".\n"
            "  One season can hardly show differences of the size above, so this\n"
            "  neither confirms nor overturns them. Details:\n"
            "  [RESULTS_2026.md](../analysis/process_reliability/RESULTS_2026.md).\n")


def readme():
    s = README.read_text()
    for role, before in (("batters", "\n## Result vs process for pitchers\n"),
                         ("pitchers", "\n![FIP, xERA or K-BB% each predict")):
        mark = f"<!-- 2026 check: {role} -->\n"
        s = re.sub(re.escape(mark) + r".*?" + re.escape(mark), "", s, flags=re.S)
        assert s.count(before) == 1, before
        s = s.replace(before, mark + item(role) + mark + before)
    return s


for path, text in ((HERE / "RESULTS_2026.md", results()), (README, readme())):
    if "--check" in sys.argv:
        assert path.read_text() == text, f"{path.name} differs from the JSON"
    else:
        path.write_text(text)
