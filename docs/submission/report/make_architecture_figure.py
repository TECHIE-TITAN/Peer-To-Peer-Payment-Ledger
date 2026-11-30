import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

NAVY, TEAL, AMBER, INK, MUTED, PAPER = "#16324F", "#1B8A8F", "#E09F3E", "#1F2933", "#6B7785", "#FFFFFF"
C_P, C_A, C_V = "#1B8A8F", "#E09F3E", "#5B6CC9"  # Pranjal (Raft), Anushka (ledger/storage), Vansh (network)

fig, ax = plt.subplots(figsize=(11, 5.6), dpi=200)
ax.set_xlim(0, 110)
ax.set_ylim(0, 56)
ax.axis("off")


def box(x, y, w, h, text, color, tc="white", fs=9, bold=True, alpha=1.0):
    p = FancyBboxPatch(
        (x, y), w, h, boxstyle="round,pad=0.25,rounding_size=1.1", fc=color, ec="none", alpha=alpha
    )
    ax.add_patch(p)
    ax.text(
        x + w / 2,
        y + h / 2,
        text,
        ha="center",
        va="center",
        color=tc,
        fontsize=fs,
        fontweight="bold" if bold else "normal",
        linespacing=1.25,
    )


def arrow(x1, y1, x2, y2, color=INK, style="-|>", ls="-", lw=1.4):
    ax.add_patch(
        FancyArrowPatch(
            (x1, y1), (x2, y2), arrowstyle=style, mutation_scale=11, lw=lw, color=color, linestyle=ls
        )
    )


# client
box(1, 22, 16, 12, "Wallet /\nload generator", NAVY, fs=9)
ax.text(9, 19.4, "signs transfers\n(Ed25519)", ha="center", va="top", fontsize=8, color=MUTED)

# node outline
ax.add_patch(
    FancyBboxPatch((22, 3), 64, 49, boxstyle="round,pad=0.3,rounding_size=1.5", fc="#F3F6F9", ec=NAVY, lw=1.6)
)
ax.text(
    54,
    49.2,
    "one LedgerNet node  (a separate process, x5)",
    ha="center",
    va="center",
    fontsize=10.5,
    color=NAVY,
    fontweight="bold",
)

box(26, 36, 24, 8, "Ledger service\nprecheck, redirect, reply", C_V)
box(26, 22, 24, 8, "RaftNode\nelection, replication,\ncommit, apply", C_P)
box(58, 22, 24, 8, "Ledger state machine\nrules, SQLite, hash chain", C_A)
box(26, 8, 24, 8, "Write-ahead log\n+ snapshot files (fsync)", C_A)
box(58, 8, 24, 8, "gRPC transport\n+ fault injector", C_V)
box(58, 36, 24, 8, "Admin service\nSetFaults / ClearFaults", C_V, alpha=0.85)

arrow(17, 29, 26, 40)  # client -> service
ax.text(10, 39.5, "SubmitTransfer", fontsize=8, color=INK, ha="center")
arrow(38, 36, 38, 30)  # service -> raft
ax.text(39.2, 33, "propose", fontsize=8, color=INK, va="center")
arrow(50, 26, 58, 26)  # raft -> ledger
ax.text(54, 27.4, "apply\n(in order)", fontsize=7.8, color=INK, ha="center", va="bottom")
arrow(38, 22, 38, 16)  # raft -> wal
ax.text(39.2, 19, "append\n(fsync)", fontsize=7.8, color=INK, va="center")
arrow(46, 22, 62, 16, color=C_V, style="<|-|>")  # raft <-> transport
ax.text(71, 19, "Raft RPCs", fontsize=8, color=C_V, ha="center")

# peers
for i, y in enumerate([42, 31, 20, 9]):
    box(93, y, 13, 7, f"n{i+2}", NAVY, fs=10)
    arrow(82, 12, 93, y + 3.5, color=C_V, style="<|-|>", lw=1.1, ls="--")
ax.text(99.5, 51, "other 4 nodes", ha="center", fontsize=8.5, color=MUTED)

# legend
for i, (c, t) in enumerate(
    [
        (C_P, "Pranjal: consensus"),
        (C_A, "Anushka: ledger, storage, security"),
        (C_V, "Vansh: network, runtime, tests"),
    ]
):
    ax.add_patch(
        FancyBboxPatch((1 + i * 36, 0.2), 2, 2, boxstyle="round,pad=0.05,rounding_size=0.4", fc=c, ec="none")
    )
    ax.text(4 + i * 36, 1.2, t, va="center", fontsize=8.5, color=INK)

plt.savefig("fig_architecture.png", bbox_inches="tight", facecolor="white")
print("ok")
