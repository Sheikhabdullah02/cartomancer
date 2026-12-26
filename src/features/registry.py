"""Stage 6 - declarative feature registry.

Every feature is described by metadata (FeatureSpec). The engine (features/engine.py) turns the
metadata into Spark expressions; nothing about an individual feature is hard-coded elsewhere.

Temporal rule shared by ALL historical features
-----------------------------------------------
For an anchor at time T, a history window of length W covers source events with
        T - W  <=  event_ts  <=  T - 1 ms        (W = unbounded for the 'all' window)
so events at T itself (the anchor event, and any other event sharing the same millisecond) are
excluded. Retailrocket gives no sequence number, so events with identical timestamps cannot be
ordered; treating them as "not yet known" is the conservative choice.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Optional, Tuple

from src.configuration.settings import WINDOWS_MS

ALL = ("view", "addtocart", "transaction")
LEAK_HISTORY = "Only events with ts <= anchor_ts - 1ms; same-timestamp events excluded"
LEAK_DERIVED = "Ratio of two leakage-safe historical features; no additional data source"
LEAK_CONTEXT = "Function of the anchor timestamp only (known at prediction time)"


@dataclass(frozen=True)
class FeatureSpec:
    name: str
    entity: str                       # visitor | item | visitor_item | context
    source_events: Tuple[str, ...]
    window: str                       # 1h | 24h | 7d | all | n/a
    aggregation: str                  # count | count_distinct | seconds_since_last | seconds_since_first | ratio | calendar
    kind: str                         # window | cumulative | recency | derived | context
    leakage_rule: str
    dtype: str                        # long | double | int
    description: str                  # business interpretation
    distinct_of: Optional[str] = None  # for count_distinct: 'item' | 'visitor' | 'day'
    expression: Optional[str] = None  # for ratio/calendar: Spark SQL expression over other columns

    def as_row(self) -> dict:
        d = asdict(self)
        d["source_events"] = ",".join(self.source_events)
        d["expression"] = self.expression or ""
        d["distinct_of"] = self.distinct_of or ""
        return d


def _kind(w: str) -> str:
    return "cumulative" if w == "all" else "window"


def _wtxt(w: str) -> str:
    return "the entire history before the anchor" if w == "all" else f"the {w} before the anchor"


def _count(prefix, entity, who, label, events, windows):
    out = []
    for w in windows:
        total = events == ALL
        out.append(FeatureSpec(
            name=f"{prefix}_{label}_{w}", entity=entity, source_events=events, window=w,
            aggregation="count", kind=_kind(w), leakage_rule=LEAK_HISTORY, dtype="long",
            description=f"Number of {'events of any type' if total else '/'.join(events) + ' events'} by {who} in {_wtxt(w)}.",
        ))
    return out


def build_registry():
    r = []
    # ---------------- visitor level -------------------------------------------------
    V = "the visitor"
    r += _count("v", "visitor", V, "views", ("view",), ["1h", "24h", "7d", "all"])
    r += _count("v", "visitor", V, "carts", ("addtocart",), ["24h", "7d", "all"])
    r += _count("v", "visitor", V, "purchases", ("transaction",), ["7d", "all"])
    r += _count("v", "visitor", V, "activity", ALL, ["1h", "24h", "7d", "all"])
    r += [
        FeatureSpec("v_distinct_items_all", "visitor", ALL, "all", "count_distinct", "cumulative", LEAK_HISTORY, "long",
                    "Breadth of browsing: distinct items the visitor touched before the anchor.", distinct_of="item"),
        FeatureSpec("v_active_days_all", "visitor", ALL, "all", "count_distinct", "cumulative", LEAK_HISTORY, "long",
                    "Number of distinct UTC calendar days with activity (loyalty / return behaviour).", distinct_of="day"),
        FeatureSpec("v_secs_since_last_activity", "visitor", ALL, "all", "seconds_since_last", "recency", LEAK_HISTORY, "double",
                    "Seconds since the visitor's previous event of any type (null = first ever activity)."),
        FeatureSpec("v_secs_since_first_activity", "visitor", ALL, "all", "seconds_since_first", "recency", LEAK_HISTORY, "double",
                    "Visitor tenure: seconds since the visitor's first observed event (null = no history)."),
        FeatureSpec("v_view_share_all", "visitor", ("view",), "all", "ratio", "derived", LEAK_DERIVED, "double",
                    "Share of the visitor's history that is browsing (null when no history).",
                    expression="CASE WHEN v_activity_all > 0 THEN v_views_all / v_activity_all END"),
        FeatureSpec("v_cart_share_all", "visitor", ("addtocart",), "all", "ratio", "derived", LEAK_DERIVED, "double",
                    "Share of the visitor's history that is add-to-cart (null when no history).",
                    expression="CASE WHEN v_activity_all > 0 THEN v_carts_all / v_activity_all END"),
        FeatureSpec("v_purchase_share_all", "visitor", ("transaction",), "all", "ratio", "derived", LEAK_DERIVED, "double",
                    "Share of the visitor's history that is purchasing - a buyer-intent indicator (null when no history).",
                    expression="CASE WHEN v_activity_all > 0 THEN v_purchases_all / v_activity_all END"),
    ]
    # ---------------- item level ----------------------------------------------------
    I = "all visitors on the item"
    r += _count("i", "item", I, "views", ("view",), ["1h", "24h", "7d", "all"])
    r += _count("i", "item", I, "carts", ("addtocart",), ["24h", "7d", "all"])
    r += _count("i", "item", I, "purchases", ("transaction",), ["7d", "all"])
    r += _count("i", "item", I, "activity", ALL, ["24h", "all"])
    r += [
        FeatureSpec("i_distinct_visitors_all", "item", ALL, "all", "count_distinct", "cumulative", LEAK_HISTORY, "long",
                    "Reach: distinct visitors who interacted with the item before the anchor.", distinct_of="visitor"),
        FeatureSpec("i_secs_since_last_activity", "item", ALL, "all", "seconds_since_last", "recency", LEAK_HISTORY, "double",
                    "Seconds since anyone last interacted with the item (null = item never seen before)."),
        FeatureSpec("i_cart_to_view_rate_all", "item", ("view", "addtocart"), "all", "ratio", "derived", LEAK_DERIVED, "double",
                    "Historical add-to-cart events per view of the item (null when no prior views).",
                    expression="CASE WHEN i_views_all > 0 THEN i_carts_all / i_views_all END"),
        FeatureSpec("i_purchase_to_cart_rate_all", "item", ("addtocart", "transaction"), "all", "ratio", "derived", LEAK_DERIVED, "double",
                    "Historical purchases per add-to-cart of the item - past conversion quality (null when no prior carts).",
                    expression="CASE WHEN i_carts_all > 0 THEN i_purchases_all / i_carts_all END"),
    ]
    # ---------------- visitor-item relationship -------------------------------------
    VI = "the same visitor on the same item"
    r += _count("vi", "visitor_item", VI, "views", ("view",), ["1h", "24h", "7d", "all"])
    r += [
        FeatureSpec("vi_purchases_all", "visitor_item", ("transaction",), "all", "count", "cumulative", LEAK_HISTORY, "long",
                    "Earlier purchases of this very item by this visitor (repeat-purchase signal).",
                    ),
        FeatureSpec("vi_prior_interactions_all", "visitor_item", ALL, "all", "count", "cumulative", LEAK_HISTORY, "long",
                    "All earlier interactions of this visitor with this item. Prior add-to-carts are impossible "
                    "by construction (the anchor IS the first add-to-cart), so this equals views + purchases."),
        FeatureSpec("vi_secs_since_last_interaction", "visitor_item", ALL, "all", "seconds_since_last", "recency", LEAK_HISTORY, "double",
                    "Seconds since the visitor last looked at / bought this item (null = first contact is the cart add)."),
        FeatureSpec("vi_secs_since_first_interaction", "visitor_item", ALL, "all", "seconds_since_first", "recency", LEAK_HISTORY, "double",
                    "Length of the consideration phase: seconds since the visitor first touched the item (null = none)."),
    ]
    # ---------------- context (known at prediction time) -----------------------------
    r += [
        FeatureSpec("anchor_hour_utc", "context", (), "n/a", "calendar", "context", LEAK_CONTEXT, "int",
                    "Hour of day (UTC) of the add-to-cart: purchase propensity varies over the day.",
                    expression="hour(prediction_time)"),
        FeatureSpec("anchor_dayofweek", "context", (), "n/a", "calendar", "context", LEAK_CONTEXT, "int",
                    "Day of week (1=Sunday..7=Saturday) of the add-to-cart: weekday vs weekend behaviour.",
                    expression="dayofweek(prediction_time)"),
    ]
    names = [s.name for s in r]
    assert len(names) == len(set(names)), "duplicate feature names in registry"
    return r


REGISTRY = build_registry()
FEATURE_NAMES = [s.name for s in REGISTRY]
ENTITY_KEYS = {"visitor": ["visitorid"], "item": ["itemid"], "visitor_item": ["visitorid", "itemid"]}
WINDOW_MS = WINDOWS_MS
