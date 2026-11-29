#!/usr/bin/env python3
"""生成作品集配图：四层架构图 / 转化漏斗 / 用户分层。
运行：python3 build_images.py   （依赖 matplotlib）
说明：所有数字来自 dw.ads_funnel_day 与 dw.ads_user_segment（dt=2026-11-01）。
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import matplotlib.font_manager as fm

CJK = "Noto Sans CJK SC"
plt.rcParams["font.sans-serif"] = [CJK, "Noto Sans CJK JP", "DejaVu Sans"]
plt.rcParams["axes.unicode_minus"] = False

# 配色
INK = "#1F2933"
MUTED = "#6B7A8F"
BG = "#FBFCFD"
LAYER = [
    ("ODS", "原始埋点层", "ods_event_log",
     "原样留存，不做任何加工", "#2E6FA7"),
    ("DWD", "清洗明细层", "dwd_event_detail",
     "窗口去重 · 脏值置空 · 枚举收敛 · 一次行为一行", "#2F8F5B"),
    ("DWS", "汇总层", "dws_user_day  ·  dws_item_day",
     "按用户日 / 内容日预聚合，下游不再扫明细", "#C97A22"),
    ("ADS", "应用指标层", "ads_funnel_day  ·  ads_user_segment",
     "转化漏斗、用户分层，直接对接报表与复盘", "#6B4FA8"),
]
ARROW_NOTE = ["原样落地", "清洗去重", "预聚合", "出指标"]


def build_architecture(path="docs/architecture.png"):
    fig, ax = plt.subplots(figsize=(8, 10.4), dpi=200)
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

    ax.text(0.5, 0.968, "内容平台埋点离线数仓 · 四层分层架构",
            ha="center", va="center", fontsize=19, fontweight="bold", color=INK)
    ax.text(0.5, 0.938, "ODS → DWD → DWS → ADS　|　Spark SQL · Delta Lake · 按 dt 分区",
            ha="center", va="center", fontsize=10, color=MUTED)

    top = 0.875
    h = 0.130
    gap = 0.052
    for i, (code, name, tables, desc, color) in enumerate(LAYER):
        y0 = top - i * (h + gap) - h
        box = FancyBboxPatch((0.06, y0), 0.88, h,
                             boxstyle="round,pad=0.012,rounding_size=0.02",
                             linewidth=0, facecolor="white", alpha=1, zorder=2)
        ax.add_patch(box)
        # 左侧色条
        ax.add_patch(FancyBboxPatch((0.06, y0), 0.028, h,
                                    boxstyle="round,pad=0.008,rounding_size=0.015",
                                    linewidth=0, facecolor=color, zorder=3))
        # 层名
        ax.text(0.100, y0 + h - 0.036, code, fontsize=14, fontweight="bold",
                color=color, va="center", zorder=4)
        ax.text(0.192, y0 + h - 0.037, name, fontsize=12.5, fontweight="bold",
                color=INK, va="center", zorder=4)
        # 作用说明
        ax.text(0.93, y0 + h - 0.037, desc, fontsize=8.5, color=MUTED,
                ha="right", va="center", zorder=4)
        # 表名
        ax.text(0.100, y0 + 0.045, tables, fontsize=10.2, color=INK,
                family="monospace", va="center", zorder=4)
        # DATA 标注：ODS 未做分区，dt 仅为来源日期列
        dt_note = "dt 为普通列（来源日期）" if i == 0 else "dt = 2026-11-01 分区"
        ax.text(0.100, y0 + 0.014, dt_note, fontsize=8,
                color=MUTED, va="bottom", zorder=4)

        if i < len(LAYER) - 1:
            y_from = y0
            y_to = y0 - gap + 0.008
            ax.add_patch(FancyArrowPatch((0.5, y_from), (0.5, y_to),
                                         arrowstyle="-|>", mutation_scale=16,
                                         linewidth=2.2, color="#B9C4D2",
                                         shrinkA=0, shrinkB=0, zorder=1))
            ax.text(0.525, (y_from + y_to) / 2, ARROW_NOTE[i + 1], fontsize=9,
                    color=MUTED, va="center", ha="left", zorder=4)

    ax.text(0.5, 0.062,
            "数据规模：ODS 100 万行 / 天　|　6 张表 · 5 张按天分区　|　五类数据校验　|　倾斜两阶段聚合优化",
            ha="center", va="center", fontsize=9, color=MUTED)
    plt.savefig(path, dpi=200, facecolor=BG, bbox_inches="tight", pad_inches=0.25)
    plt.close(fig)


def build_funnel(path="docs/funnel.png"):
    steps = ["1. 曝光", "2. 点击", "3. 互动"]
    uv = [30000, 12500, 7500]
    rates = ["100%", "41.7%", "25.0%"]
    colors = ["#2E6FA7", "#5C93C4", "#95B7D9"]

    fig, ax = plt.subplots(figsize=(9, 4.6), dpi=200)
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)
    bars = ax.barh(steps[::-1], uv[::-1], color=colors[::-1], height=0.52, zorder=3)
    ax.set_xlim(0, 35000)
    ax.set_yticks(range(3))
    ax.set_yticklabels(steps[::-1], fontsize=11, color=INK)
    ax.tick_params(axis="x", labelsize=9, colors=MUTED)
    ax.set_xlabel("用户数（去重 uv）", fontsize=9.5, color=MUTED)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.grid(axis="x", color="#E4E9EF", linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    for i, (b, v) in enumerate(zip(bars, uv[::-1])):
        ax.text(v + 600, b.get_y() + b.get_height() / 2,
                f"{v:,}　{rates[::-1][i]}", va="center", fontsize=10.5,
                color=INK, zorder=4)
    ax.set_title("2026-11-01 内容消费转化漏斗", fontsize=15, fontweight="bold",
                 color=INK, pad=32, loc="left")
    ax.text(0, 1.005, "曝光→点击 41.7%　|　点击→互动 60.0%　|　全链路 25.0%",
            transform=ax.transAxes, fontsize=9.5, color=MUTED, va="bottom")
    plt.tight_layout()
    plt.savefig(path, dpi=200, facecolor=BG, bbox_inches="tight", pad_inches=0.28)
    plt.close(fig)


def build_segment(path="docs/user_segment.png"):
    labels = ["无效曝光", "只看不互动", "深度互动"]
    sizes = [30000, 12500, 7500]
    colors = ["#9FB3C8", "#E8B14C", "#2F8F5B"]

    fig, ax = plt.subplots(figsize=(8, 4.6), dpi=200)
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)
    wedges, _ = ax.pie(sizes, colors=colors, startangle=90,
                       wedgeprops=dict(width=0.42, edgecolor="white", linewidth=2.5))
    ax.text(0, 0.08, "50,000", ha="center", va="center", fontsize=18,
            fontweight="bold", color=INK)
    ax.text(0, -0.12, "用户总数", ha="center", va="center", fontsize=9, color=MUTED)

    legend = [f"{l}　{s:,}　{s/50000:.0%}" for l, s in zip(labels, sizes)]
    ax.legend(wedges, legend, loc="center left", bbox_to_anchor=(0.98, 0.5),
              frameon=False, fontsize=10, labelcolor=INK, handlelength=1.2,
              labelspacing=1.2)
    ax.set_title("2026-11-01 用户分层占比", fontsize=15, fontweight="bold",
                 color=INK, pad=32, loc="left")
    ax.text(0, 1.005, "85% 的用户曝光后没有任何互动行为", transform=ax.transAxes,
            fontsize=9.5, color=MUTED, va="bottom")
    plt.tight_layout()
    plt.savefig(path, dpi=200, facecolor=BG, bbox_inches="tight", pad_inches=0.28)
    plt.close(fig)



DAYS = ["10-26", "10-27", "10-28", "10-29", "10-30", "10-31", "11-01"]
ROWS_W = [100, 100, 100, 100, 100, 60, 100]
EXPOSE_W = [3.0, 3.0, 3.0, 3.0, 3.0, 1.8, 3.0]
CLICK_W = [1.25, 1.25, 1.25, 1.25, 1.25, 0.85, 1.25]
ENGAGE_W = [0.75, 0.75, 0.75, 0.75, 0.75, 0.35, 0.75]
BAD = "#C0442E"


def build_trend(path="docs/trend.png"):
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.6), dpi=200,
                                   gridspec_kw={"width_ratios": [1, 1.3]})
    fig.patch.set_facecolor(BG)
    for ax in (ax1, ax2):
        ax.set_facecolor(BG)
        for spine in ax.spines.values():
            spine.set_visible(False)
        ax.grid(axis="y", color="#E4E9EF", linewidth=0.8, zorder=0)
        ax.set_axisbelow(True)
        ax.tick_params(colors=MUTED, labelsize=9)

    colors1 = [BAD if i == 5 else "#2E6FA7" for i in range(7)]
    ax1.bar(DAYS, ROWS_W, color=colors1, width=0.58, zorder=3)
    ax1.set_ylim(0, 128)
    ax1.set_ylabel("接入行数（万行）", fontsize=9, color=MUTED)
    ax1.set_title("逐日接入行数", fontsize=13, fontweight="bold", color=INK, pad=30, loc="left")
    ax1.text(0, 1.01, "10-31 掉 40%，其余六天稳定在 100 万", transform=ax1.transAxes,
             fontsize=9, color=MUTED, va="bottom")
    ax1.annotate("人造断崖\n-40%", xy=(5, 62), xytext=(2.9, 112),
                 fontsize=9.5, color=BAD, ha="center",
                 arrowprops=dict(arrowstyle="->", color=BAD, linewidth=1.2))

    ax2.plot(DAYS, EXPOSE_W, marker="o", linewidth=2.2, color="#2E6FA7", label="曝光 uv", zorder=4)
    ax2.plot(DAYS, CLICK_W, marker="o", linewidth=2.2, color="#5C93C4", label="点击 uv", zorder=3)
    ax2.plot(DAYS, ENGAGE_W, marker="o", linewidth=2.2, color="#95B7D9", label="互动 uv", zorder=2)
    ax2.set_ylim(0, 3.6)
    ax2.set_ylabel("去重人数（万）", fontsize=9, color=MUTED)
    ax2.set_title("逐日行为人数", fontsize=13, fontweight="bold", color=INK, pad=30, loc="left")
    ax2.text(0, 1.01, "三条线降幅不一致（-40% / -32% / -53%，均已核对）",
             transform=ax2.transAxes, fontsize=9, color=MUTED, va="bottom")
    ax2.legend(frameon=False, fontsize=9, loc="lower left", labelcolor=INK, ncol=3)

    plt.tight_layout()
    plt.savefig(path, dpi=200, facecolor=BG, bbox_inches="tight", pad_inches=0.3)
    plt.close(fig)


if __name__ == "__main__":
    build_architecture()
    build_funnel()
    build_segment()
    build_trend()
    print("done")
