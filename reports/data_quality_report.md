# Data Quality Report - Retailrocket `events.csv`

## Headline metrics

| Metric | Value |
|---|---|
| total_events | 2756101 |
| unique_visitors | 1407580 |
| unique_items | 235061 |
| min_ts_ms | 1430622004384 |
| max_ts_ms | 1442545187788 |
| min_event_time_utc | 2015-05-03 03:00:04.384 |
| max_event_time_utc | 2015-09-18 02:59:47.788 |
| null_ts_ms | 0 |
| null_visitorid | 0 |
| null_itemid | 0 |
| null_event | 0 |
| null_transactionid | 2733644 |
| invalid_event_types | 0 |
| transactions_with_id | 22457 |
| transactions_without_id | 0 |
| non_transactions_with_id | 0 |
| exact_duplicate_rows | 460 |
| events_addtocart | 69332 |
| events_transaction | 22457 |
| events_view | 2664312 |
| rows_after_cleaning | 2755641 |
| distinct_transaction_ids | 17672 |

## Cleaning log

| Step | Rows | Cumulative rows removed |
|---|---:|---:|
| input rows | 2,756,101 | 0 |
| R1 null key fields removed | 0 | 0 |
| R2 invalid event type removed | 0 | 0 |
| R3 exact duplicates removed | 460 | 460 |
| rows after cleaning | 2,755,641 | 460 |

## Findings and decisions

* 2,756,101 raw events from 1,407,580 visitors on 235,061 items, spanning 2015-05-03 03:00:04.384 to 2015-09-18 02:59:47.788 (UTC).
* Event types: view=2664312, addtocart=69332, transaction=22457; invalid event types found: 0.
* Missing values: visitorid=0, itemid=0, event=0, timestamp=0. transactionid is null on 2733644 rows by design: it is populated only for 'transaction' events (22457 with id, 0 without; 0 non-transaction rows carry an id).
* Exact duplicate rows: 460. They were removed (rule R3): a repeated identical log line adds no behavioural information and would inflate every historical count. Rows kept: 2,755,641.
* Timestamps are Unix milliseconds; they were converted to Spark timestamps in UTC and the original value was kept as `ts_ms`.
* Rules R1 (missing key fields) and R2 (invalid event type) removed 0 and 0 rows respectively; they stay in the pipeline as guards.
