# Feature Dictionary

45 model features, generated from the declarative registry (`src/features/registry.py`).

**Temporal rule for every historical feature:** for an anchor at time *T* a window of length *W* covers source events with `T - W <= ts <= T - 1 ms`; the anchor event and every other event sharing timestamp *T* are excluded. 'all' = unbounded history before *T*. Count features are 0 when there is no history; recency/ratio features are null when undefined.

| Feature | Level | Source events | Window | Aggregation | Kind | Type | Business interpretation |
|---|---|---|---|---|---|---|---|
| `v_views_1h` | visitor | view | 1h | count | window | long | Number of view events by the visitor in the 1h before the anchor. |
| `v_views_24h` | visitor | view | 24h | count | window | long | Number of view events by the visitor in the 24h before the anchor. |
| `v_views_7d` | visitor | view | 7d | count | window | long | Number of view events by the visitor in the 7d before the anchor. |
| `v_views_all` | visitor | view | all | count | cumulative | long | Number of view events by the visitor in the entire history before the anchor. |
| `v_carts_24h` | visitor | addtocart | 24h | count | window | long | Number of addtocart events by the visitor in the 24h before the anchor. |
| `v_carts_7d` | visitor | addtocart | 7d | count | window | long | Number of addtocart events by the visitor in the 7d before the anchor. |
| `v_carts_all` | visitor | addtocart | all | count | cumulative | long | Number of addtocart events by the visitor in the entire history before the anchor. |
| `v_purchases_7d` | visitor | transaction | 7d | count | window | long | Number of transaction events by the visitor in the 7d before the anchor. |
| `v_purchases_all` | visitor | transaction | all | count | cumulative | long | Number of transaction events by the visitor in the entire history before the anchor. |
| `v_activity_1h` | visitor | view,addtocart,transaction | 1h | count | window | long | Number of events of any type by the visitor in the 1h before the anchor. |
| `v_activity_24h` | visitor | view,addtocart,transaction | 24h | count | window | long | Number of events of any type by the visitor in the 24h before the anchor. |
| `v_activity_7d` | visitor | view,addtocart,transaction | 7d | count | window | long | Number of events of any type by the visitor in the 7d before the anchor. |
| `v_activity_all` | visitor | view,addtocart,transaction | all | count | cumulative | long | Number of events of any type by the visitor in the entire history before the anchor. |
| `v_distinct_items_all` | visitor | view,addtocart,transaction | all | count_distinct | cumulative | long | Breadth of browsing: distinct items the visitor touched before the anchor. |
| `v_active_days_all` | visitor | view,addtocart,transaction | all | count_distinct | cumulative | long | Number of distinct UTC calendar days with activity (loyalty / return behaviour). |
| `v_secs_since_last_activity` | visitor | view,addtocart,transaction | all | seconds_since_last | recency | double | Seconds since the visitor's previous event of any type (null = first ever activity). |
| `v_secs_since_first_activity` | visitor | view,addtocart,transaction | all | seconds_since_first | recency | double | Visitor tenure: seconds since the visitor's first observed event (null = no history). |
| `v_view_share_all` | visitor | view | all | ratio | derived | double | Share of the visitor's history that is browsing (null when no history). |
| `v_cart_share_all` | visitor | addtocart | all | ratio | derived | double | Share of the visitor's history that is add-to-cart (null when no history). |
| `v_purchase_share_all` | visitor | transaction | all | ratio | derived | double | Share of the visitor's history that is purchasing - a buyer-intent indicator (null when no history). |
| `i_views_1h` | item | view | 1h | count | window | long | Number of view events by all visitors on the item in the 1h before the anchor. |
| `i_views_24h` | item | view | 24h | count | window | long | Number of view events by all visitors on the item in the 24h before the anchor. |
| `i_views_7d` | item | view | 7d | count | window | long | Number of view events by all visitors on the item in the 7d before the anchor. |
| `i_views_all` | item | view | all | count | cumulative | long | Number of view events by all visitors on the item in the entire history before the anchor. |
| `i_carts_24h` | item | addtocart | 24h | count | window | long | Number of addtocart events by all visitors on the item in the 24h before the anchor. |
| `i_carts_7d` | item | addtocart | 7d | count | window | long | Number of addtocart events by all visitors on the item in the 7d before the anchor. |
| `i_carts_all` | item | addtocart | all | count | cumulative | long | Number of addtocart events by all visitors on the item in the entire history before the anchor. |
| `i_purchases_7d` | item | transaction | 7d | count | window | long | Number of transaction events by all visitors on the item in the 7d before the anchor. |
| `i_purchases_all` | item | transaction | all | count | cumulative | long | Number of transaction events by all visitors on the item in the entire history before the anchor. |
| `i_activity_24h` | item | view,addtocart,transaction | 24h | count | window | long | Number of events of any type by all visitors on the item in the 24h before the anchor. |
| `i_activity_all` | item | view,addtocart,transaction | all | count | cumulative | long | Number of events of any type by all visitors on the item in the entire history before the anchor. |
| `i_distinct_visitors_all` | item | view,addtocart,transaction | all | count_distinct | cumulative | long | Reach: distinct visitors who interacted with the item before the anchor. |
| `i_secs_since_last_activity` | item | view,addtocart,transaction | all | seconds_since_last | recency | double | Seconds since anyone last interacted with the item (null = item never seen before). |
| `i_cart_to_view_rate_all` | item | view,addtocart | all | ratio | derived | double | Historical add-to-cart events per view of the item (null when no prior views). |
| `i_purchase_to_cart_rate_all` | item | addtocart,transaction | all | ratio | derived | double | Historical purchases per add-to-cart of the item - past conversion quality (null when no prior carts). |
| `vi_views_1h` | visitor_item | view | 1h | count | window | long | Number of view events by the same visitor on the same item in the 1h before the anchor. |
| `vi_views_24h` | visitor_item | view | 24h | count | window | long | Number of view events by the same visitor on the same item in the 24h before the anchor. |
| `vi_views_7d` | visitor_item | view | 7d | count | window | long | Number of view events by the same visitor on the same item in the 7d before the anchor. |
| `vi_views_all` | visitor_item | view | all | count | cumulative | long | Number of view events by the same visitor on the same item in the entire history before the anchor. |
| `vi_purchases_all` | visitor_item | transaction | all | count | cumulative | long | Earlier purchases of this very item by this visitor (repeat-purchase signal). |
| `vi_prior_interactions_all` | visitor_item | view,addtocart,transaction | all | count | cumulative | long | All earlier interactions of this visitor with this item. Prior add-to-carts are impossible by construction (the anchor IS the first add-to-cart), so this equals views + purchases. |
| `vi_secs_since_last_interaction` | visitor_item | view,addtocart,transaction | all | seconds_since_last | recency | double | Seconds since the visitor last looked at / bought this item (null = first contact is the cart add). |
| `vi_secs_since_first_interaction` | visitor_item | view,addtocart,transaction | all | seconds_since_first | recency | double | Length of the consideration phase: seconds since the visitor first touched the item (null = none). |
| `anchor_hour_utc` | context | - | n/a | calendar | context | int | Hour of day (UTC) of the add-to-cart: purchase propensity varies over the day. |
| `anchor_dayofweek` | context | - | n/a | calendar | context | int | Day of week (1=Sunday..7=Saturday) of the add-to-cart: weekday vs weekend behaviour. |

## Non-feature columns in the table

| Column | Role |
|---|---|
| `anchor_id` | SHA-256 of visitorid\|itemid\|prediction_ts_ms - unique row key |
| `visitorid`, `itemid` | identifiers (do not use as model inputs) |
| `prediction_ts_ms`, `prediction_time` | anchor time: Unix ms and UTC timestamp |
| `target` | 1 if the same visitor bought the same item in (T, T+24h], else 0 |
| `split` | train / validation / test / purged (purged = within 24h before a boundary; not in any partition) |

## Deliberately excluded

* Prior add-to-cart count of the same visitor-item pair: always 0, because the anchor is the first add-to-cart.
* Number of purchases inside the 24h target window (`n_qualifying_purchases`): future information, used only to build and audit the label and not stored in the table.
* Anything computed over the whole dataset (global popularity, final totals) - would leak the future.
