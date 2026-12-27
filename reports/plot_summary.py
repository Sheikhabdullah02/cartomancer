"""Draw how the table is split by time, from validation_summary.json."""
import json
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

HERE = Path(__file__).parent
BACK, GREEN, RED, TEXT = "#E6E1C6", "#0F4A3C", "#F2351F", "#14231E"
plt.rcParams.update({"text.color": TEXT, "axes.labelcolor": TEXT, "axes.edgecolor": TEXT, "xtick.color": TEXT})
splits = json.loads((HERE / "validation_summary.json").read_text())["class_distribution"]

fig, ax = plt.subplots(figsize=(10, 2.9), facecolor=BACK)
ax.set_facecolor(BACK)
spans = [[mdates.date2num(datetime.fromisoformat(s[k])) for k in ("from", "to")] for s in splits]
for split, (start, end), shade in zip(splits, spans, (1, 0.9, 0.8)):
    ax.barh(0, end - start, left=start, height=0.6, color=GREEN, alpha=shade)
    ax.text((start + end) / 2, 0, f"{split['split'].capitalize()}\n{split['rows']:,} rows\n{split['rate']:.1%} bought",
            ha="center", va="center", color=BACK)
for (_, end), (start, _) in zip(spans, spans[1:]):
    ax.barh(0, start - end, left=end, height=0.6, color=RED)
    ax.text((start + end) / 2, 0.36, "24-hour gap", ha="center", color=TEXT)
ax.set(yticks=[], ylim=(-0.4, 0.55))
ax.xaxis.set_major_formatter(mdates.DateFormatter("%-d %b %Y"))
ax.spines[["top", "right", "left"]].set_visible(False)
fig.savefig(HERE / "split-by-time.png", dpi=150, bbox_inches="tight")
