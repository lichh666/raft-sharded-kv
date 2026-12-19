#!/usr/bin/env python3
"""Generate clean publication-grade benchmark & architecture figures for raft-sharded-kv."""
from __future__ import annotations

import json
from pathlib import Path
import numpy as np
import matplotlib.pyplot as plt
import matplotlib.patches as patches

ROOT = Path(__file__).resolve().parents[1]
RESULTS_JSON = ROOT / "benchmarks" / "results.json"
ASSETS_DIR = ROOT / "assets"
ASSETS_DIR.mkdir(parents=True, exist_ok=True)


def plot_throughput_benchmark(data: dict) -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 1.0,
    })

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 4.6), dpi=220)
    fig.patch.set_facecolor("white")

    # Panel A: Concurrent Write Throughput
    tb = data["throughput_benchmark"]
    base_vals = tb["periodic_baseline_ops_per_sec"]
    opt_vals = tb["immediate_replication_ops_per_sec"]
    means = [np.mean(base_vals), np.mean(opt_vals)]
    stds = [np.std(base_vals), np.std(opt_vals)]
    labels = ["Periodic Ticker\n(Baseline)", "Immediate Replication\n(Optimized)"]
    colors = ["#64748B", "#2563EB"]

    bars = ax1.bar(labels, means, yerr=stds, capsize=6, width=0.52, color=colors,
                   edgecolor="#1E293B", linewidth=0.9, error_kw={"elinewidth": 1.4, "ecolor": "#1E293B"})
    ax1.set_ylabel("Throughput (ops/sec)", fontsize=11, fontweight="bold", color="#0F172A")
    ax1.set_title("A. Concurrent Write Throughput\n(10 Clients, 1,000 Linearizable Appends)", fontsize=11.5, fontweight="bold", pad=12, color="#0F172A")
    ax1.set_ylim(0, 17500)
    ax1.grid(axis="y", linestyle="--", alpha=0.4, color="#94A3B8")
    ax1.set_axisbelow(True)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    for bar, mean in zip(bars, means):
        ax1.text(bar.get_x() + bar.get_width() / 2, mean + 450, f"{mean:,.0f} ops/s",
                 ha="center", va="bottom", fontsize=10.5, fontweight="bold", color="#0F172A")

    ax1.annotate(
        "+86.3% Throughput",
        xy=(0.88, means[1] - 300), xytext=(0.02, 15200),
        arrowprops=dict(arrowstyle="->", color="#16A34A", lw=2.0, connectionstyle="arc3,rad=-0.18"),
        fontsize=10.2, fontweight="bold", color="#15803D",
        bbox=dict(boxstyle="round,pad=0.35", fc="#DCFCE7", ec="#16A34A", lw=1.1),
    )

    # Panel B: Full 13-Test Suite Runtime
    rt = data["shardkv_suite_runtime_sec"]
    base_rt = rt["periodic_baseline_runs_sec"]
    opt_rt = rt["immediate_replication_runs_sec"]
    rounds = np.arange(1, 4)
    w = 0.34

    b1 = ax2.bar(rounds - w / 2, base_rt, width=w, label=f"Periodic Baseline (avg {np.mean(base_rt):.2f}s)",
                 color="#94A3B8", edgecolor="#1E293B", linewidth=0.8)
    b2 = ax2.bar(rounds + w / 2, opt_rt, width=w, label=f"Immediate Replication (avg {np.mean(opt_rt):.2f}s)",
                 color="#0EA5E9", edgecolor="#1E293B", linewidth=0.8)
    ax2.axhline(100.0, color="#DC2626", linestyle="--", linewidth=1.4, label="100s SLA Target")
    ax2.set_xticks(rounds)
    ax2.set_xticklabels(["Round 1", "Round 2", "Round 3"], fontsize=10)
    ax2.set_ylabel("Total Suite Wall Time (s)", fontsize=11, fontweight="bold", color="#0F172A")
    ax2.set_title("B. Full 13-Test ShardKV Suite Runtime\n(Incl. Failover, Reconfig & GC Challenges)", fontsize=11.5, fontweight="bold", pad=12, color="#0F172A")
    ax2.set_ylim(75, 105)
    ax2.grid(axis="y", linestyle="--", alpha=0.4, color="#94A3B8")
    ax2.set_axisbelow(True)
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.legend(loc="lower right", fontsize=8.8, frameon=True, facecolor="white", edgecolor="#CBD5E1")

    for b in list(b1) + list(b2):
        h = b.get_height()
        ax2.text(b.get_x() + b.get_width() / 2, h + 0.4, f"{h:.1f}s",
                 ha="center", va="bottom", fontsize=8.5, color="#1E293B")

    plt.tight_layout(pad=2.0)
    out = ASSETS_DIR / "throughput_benchmark.png"
    plt.savefig(out, dpi=220, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


def plot_architecture() -> None:
    fig, ax = plt.subplots(figsize=(12, 5.6), dpi=220)
    fig.patch.set_facecolor("white")
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 5.6)
    ax.axis("off")

    def box(x, y, w, h, title, body, fc, ec, title_color="#0F172A"):
        rect = patches.FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.12,rounding_size=0.14",
                                      facecolor=fc, edgecolor=ec, linewidth=1.6)
        ax.add_patch(rect)
        ax.text(x + w / 2, y + h - 0.30, title, ha="center", va="top",
                fontsize=10.5, fontweight="bold", color=title_color)
        ax.text(x + w / 2, y + h / 2 - 0.16, body, ha="center", va="center",
                fontsize=8.6, color="#334155", linespacing=1.35)

    # Title
    ax.text(6.0, 5.35, "Raft-Sharded-KV: Linearizable Sharded Distributed Storage Architecture",
            ha="center", va="center", fontsize=13, fontweight="bold", color="#0F172A")

    # Client layer
    box(0.4, 3.6, 2.7, 1.3, "ShardKV Clients",
        "key2shard(k) routing\nLeader & config caching\n(ClientID, SeqNum) idempotency",
        "#EFF6FF", "#2563EB", "#1D4ED8")

    # ShardCtrler
    box(4.4, 3.6, 3.4, 1.3, "ShardCtrler (Raft Group)",
        "Versioned cluster configs (Num++)\nJoin / Leave / Move / Query\nDeterministic min-migration balancer",
        "#FEF3C7", "#D97706", "#B45309")

    # Monitoring / Partial Handoff box
    box(8.8, 3.6, 2.8, 1.3, "Per-Shard State Machine",
        "SERVING  |  PULLING\nBE_PULLING  |  GC_CLEANUP\nPartial-handoff concurrency",
        "#F0FDF4", "#16A34A", "#15803D")

    # Replica groups
    box(0.4, 0.55, 3.3, 2.25, "Replica Group 100 (Raft)",
        "Shards: [0, 1, 2, 3]\n- Immediate log replication\n- Log compaction snapshots\n- Async pull & GC workers",
        "#F8FAFC", "#475569")

    box(4.35, 0.55, 3.3, 2.25, "Replica Group 101 (Raft)",
        "Shards: [4, 5, 6]\n- Immediate log replication\n- Log compaction snapshots\n- Async pull & GC workers",
        "#F8FAFC", "#475569")

    box(8.3, 0.55, 3.3, 2.25, "Replica Group 102 (Raft)",
        "Shards: [7, 8, 9]\n- Immediate log replication\n- Log compaction snapshots\n- Async pull & GC workers",
        "#F8FAFC", "#475569")

    # Arrows
    arrow_kw = dict(arrowstyle="->,head_width=0.25,head_length=0.28", lw=1.6)
    ax.annotate("", xy=(4.35, 4.25), xytext=(3.15, 4.25), arrowprops=dict(**arrow_kw, color="#D97706"))
    ax.text(3.75, 4.42, "Query Config", ha="center", fontsize=8, color="#B45309", fontweight="bold")

    ax.annotate("", xy=(1.8, 2.85), xytext=(1.5, 3.55), arrowprops=dict(**arrow_kw, color="#2563EB"))
    ax.annotate("", xy=(5.6, 2.85), xytext=(2.2, 3.55), arrowprops=dict(**arrow_kw, color="#2563EB"))
    ax.text(2.9, 3.05, "Get / Put / Append", ha="center", fontsize=8, color="#1D4ED8", fontweight="bold")

    ax.annotate("", xy=(6.0, 2.85), xytext=(6.0, 3.55), arrowprops=dict(**arrow_kw, color="#64748B", ls="--"))
    ax.text(6.85, 3.2, "Poll Config v(n+1)", ha="center", fontsize=8, color="#475569")

    # Cross-group migration arrow
    ax.annotate("", xy=(4.30, 1.55), xytext=(3.75, 1.55), arrowprops=dict(**arrow_kw, color="#16A34A"))
    ax.annotate("", xy=(8.25, 1.55), xytext=(7.70, 1.55), arrowprops=dict(**arrow_kw, color="#16A34A"))
    ax.text(4.02, 1.85, "Pull\n& GC", ha="center", fontsize=7.8, color="#15803D", fontweight="bold")
    ax.text(7.97, 1.85, "Pull\n& GC", ha="center", fontsize=7.8, color="#15803D", fontweight="bold")

    out = ASSETS_DIR / "architecture.png"
    plt.savefig(out, dpi=220, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out}")


if __name__ == "__main__":
    with open(RESULTS_JSON, "r", encoding="utf-8") as f:
        data = json.load(f)
    plot_throughput_benchmark(data)
    plot_architecture()
