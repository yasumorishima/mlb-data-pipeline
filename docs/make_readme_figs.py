"""README figures for non-engineers (2026-12-03).

Draws two images into docs/images/:
  readme_flow_ja.png    -- how the data flows (boxes drawn here; no data)
  readme_steals_ja.gif  -- MLB stolen bases per team-game by season, computed from
                           the public HF dataset at a pinned revision (no number typed by hand)

Run from the repo root:  python docs/make_readme_figs.py
Needs: pandas, pyarrow, matplotlib, pillow, a CJK font (WenQuanYi Zen Hei).
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
import pandas as pd
from PIL import Image

REV = "fe783d270a4a6a715f47787173ad29334f73e433"  # HF main on 2026-11-30 (weekly refresh)
BASE = f"https://huggingface.co/datasets/yasumorishima/mlb-stats/resolve/{REV}/"
OUT = Path(__file__).resolve().parent / "images"

plt.rcParams["font.family"] = ["WenQuanYi Zen Hei", "sans-serif"]
plt.rcParams["axes.unicode_minus"] = False
TEXT, TEXT2, GRID, BLUE, ORANGE = "#191919", "#666666", "#e5e5e5", "#257de0", "#f47230"


def flow():
    fig, ax = plt.subplots(figsize=(6.4, 7.2), dpi=150)
    ax.set_xlim(0, 10); ax.set_ylim(0, 12); ax.axis("off")
    steps = [
        ("データの出どころ", "Baseball Savant（打球速度・走力など）\nMLB Stats API（打撃・投球成績）"),
        ("毎週月曜に自動で取得", "GitHub Actions（無料の自動実行）"),
        ("点検", "表ごとに行数・欠けた年・重複を確認\n通った表だけ次へ（落ちたら赤で止まる）"),
        ("公開して保存", "Hugging Face（誰でもダウンロードできる場所）"),
        ("分析用の表に組み立て", "dbt（SQL で集計）＋ 検算テスト"),
        ("見る・使う", "Looker Studio / Tableau のダッシュボード\nBigQuery（無料枠）・ほかの分析プロジェクト"),
    ]
    h, gap, top = 1.55, 0.42, 11.8
    for i, (head, body) in enumerate(steps):
        y = top - i * (h + gap) - h
        ax.add_patch(FancyBboxPatch((0.4, y), 9.2, h, boxstyle="round,pad=0,rounding_size=0.25",
                                    fc="#eef4fc", ec=BLUE, lw=1.5))
        ax.text(0.8, y + h - 0.38, f"{i + 1}. {head}", fontsize=12.5, color=TEXT, va="center",
                fontweight="bold")
        ax.text(0.8, y + 0.52, body, fontsize=9.5, color=TEXT2, va="center", linespacing=1.4)
        if i < len(steps) - 1:
            ax.annotate("", xy=(5, y - gap + 0.03), xytext=(5, y - 0.03),
                        arrowprops=dict(arrowstyle="-|>", color=BLUE, lw=1.8))
    fig.savefig(OUT / "readme_flow_ja.png", bbox_inches="tight", facecolor="white")
    plt.close(fig)


def steals():
    bat = pd.read_parquet(BASE + "statsapi_batting.parquet",
                          columns=["season", "stolenBases", "plateAppearances", "is_partial"])
    pit = pd.read_parquet(BASE + "statsapi_pitching.parquet",
                          columns=["season", "gamesStarted", "battersFaced"])
    g = bat.groupby("season").agg(sb=("stolenBases", "sum"), pa=("plateAppearances", "sum"),
                                  partial=("is_partial", "max"))
    g["team_games"] = pit.groupby("season")["gamesStarted"].sum()  # one starter per team per game
    g["bf"] = pit.groupby("season")["battersFaced"].sum()
    g = g[~g["partial"]]
    assert (g["pa"] == g["bf"]).all(), "batting PA and pitching BF disagree"
    g["per_game"] = g["sb"] / g["team_games"]
    seasons, vals = list(g.index), list(g["per_game"])
    before = g.loc[2015:2022, "per_game"].mean()
    after = g.loc[2023:, "per_game"].mean()
    print(g[["sb", "team_games", "per_game"]].round(3).to_string())

    frames = []
    for k in list(range(1, len(seasons) + 1)) + [len(seasons)] * 12:
        fig, ax = plt.subplots(figsize=(6.4, 4.4), dpi=110)
        ax.plot(seasons[:k], vals[:k], color=BLUE, lw=2.2, marker="o", ms=7,
                markeredgecolor="white", markeredgewidth=1.5, zorder=3)
        ax.axvline(2022.5, color=ORANGE, lw=1.5, ls="--", zorder=1)
        ax.text(2022.35, 0.80, "2023 ルール変更\n（ピッチクロック・\n牽制の回数制限・\n大きいベース）", ha="right",
                va="top", fontsize=9, color=TEXT2)
        for s, v in zip(seasons[:k], vals[:k]):
            if s in (seasons[0], 2022, 2023, seasons[-1]):
                ax.text(s, v + 0.025, f"{v:.2f}", ha="center", fontsize=9.5, color=TEXT)
        ax.set_xlim(seasons[0] - 0.6, seasons[-1] + 0.6); ax.set_ylim(0.35, 0.85)
        ax.set_xticks(seasons); ax.set_xticklabels([f"{s % 100:02d}" for s in seasons])
        ax.set_xlabel("シーズン（20xx 年）", color=TEXT2, fontsize=9.5)
        ax.set_ylabel("1 チーム 1 試合あたりの盗塁", color=TEXT2, fontsize=9.5)
        ax.grid(axis="y", color=GRID); ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)
        for sp in ("left", "bottom"):
            ax.spines[sp].set_color("#bbbbbb")
        ax.tick_params(colors=TEXT2, labelsize=9)
        ax.set_title(f"2023 年から盗塁が約 {after / before:.1f} 倍に増えた（MLB 全体）",
                     fontsize=12.5, color=TEXT, loc="left")
        fig.text(0.01, 0.005, f"MLB Stats API（HF yasumorishima/mlb-stats @ {REV[:7]}）から集計。"
                 f"2015-22 平均 {before:.2f} → 2023 年以降 {after:.2f}。2020 は 60 試合",
                 fontsize=7, color=TEXT2)
        fig.tight_layout(rect=(0, 0.03, 1, 1))
        fig.canvas.draw()
        frames.append(Image.fromarray(__import__("numpy").asarray(fig.canvas.buffer_rgba())).convert("RGB"))
        plt.close(fig)
    pal = frames[-1].quantize(colors=64)
    q = [f.quantize(palette=pal) for f in frames]
    q[0].save(OUT / "readme_steals_ja.gif", save_all=True, append_images=q[1:],
              duration=[350] * len(seasons) + [250] * 12, loop=0, optimize=True)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    flow()
    steals()
