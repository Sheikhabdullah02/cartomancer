# Validation Report

Run completed: 2026-11-04 17:24:25 UTC | Spark 3.5.3 | Python 3.13.18 | total wall time 147.6s

## Row counts

| Item | Rows |
|---|---:|
| raw events | 2,756,101 |
| events after cleaning | 2,755,641 |
| anchors (all first add-to-carts) | 62,025 |
| anchors excluded: 24h outcome window beyond end of log | 233 |
| final feature table rows | 61,792 |
| train | 42,685 |
| validation | 8,862 |
| test | 9,269 |
| purged (24h guard bands, flagged in table) | 976 |
| positive targets (full table) | 18,443 |

## Class distribution

| Partition | Rows | Positives | Positive rate | Anchor time range (UTC) |
|---|---:|---:|---:|---|
| train | 42,685 | 12,961 | 0.3036 | 2015-05-03 03:00:04 -> 2015-08-03 04:20:25 |
| validation | 8,862 | 2,579 | 0.2910 | 2015-08-04 04:31:09 -> 2015-08-25 05:28:50 |
| test | 9,269 | 2,602 | 0.2807 | 2015-08-26 05:32:00 -> 2015-09-17 02:58:53 |

## Integrity and leakage checks

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | anchors: one per visitor-item pair, none null, none preceded by an earlier add-to-cart | PASS | {'anchor_rows': 62025, 'distinct_addtocart_pairs': 62025, 'pairs_with_more_than_one_anchor': 0, 'null_key_rows': 0, 'addtocarts_earlier_than_anchor': 0} |
| 2 | feature rows == anchor rows (no row multiplication through joins) | PASS | feature rows=61792, anchors=61792 |
| 3 | one row per anchor | PASS | table rows=61792, expected anchors=61792 |
| 4 | anchor_id unique | PASS | distinct anchor_id vs 61792 |
| 5 | visitor-item pair unique (first add-to-cart only) | PASS | distinct pairs=61792 |
| 6 | visitor-item-anchor unique | PASS | distinct triples=61792 |
| 7 | no null identifiers/timestamps | PASS | rows with null id/ts=0 |
| 8 | target is binary and non-null | PASS | invalid target rows=0 |
| 9 | no negative counts/durations | PASS | offenders=none |
| 10 | recency > 0 (same-timestamp events excluded) | PASS | rows with recency<=0: 0 |
| 11 | partitions are disjoint subsets of the table | PASS | partition rows=60816, table rows=61792, purged=976 |
| 12 | no anchor appears in two partitions | PASS | union distinct vs sum |
| 13 | identical schema across partitions | PASS | 52 columns |
| 14 | chronological order incl. 24h purge | PASS | train max=1438575625005, val=1438662669497..1440480530329, test min=1440567120244, b1=1438662669497, b2=1440567120244 |
| 15 | class balance plausible (0 < positive rate < 50% in every partition) | PASS | train=0.3036, validation=0.2910, test=0.2807 |
| 16 | target re-derived independently (timestamp interval join) | PASS | mismatching rows=0 |
| 17 | brute-force join reconciliation of base historical features | PASS | 38 base features x 6165 sampled anchors; mismatching features=none |
| 18 | future-invariance (features unchanged when all events after a cutoff are deleted) | PASS | 30896 anchors at/before cutoff recomputed; differing features=none |
| 19 | parquet round trip identical (content hash) | PASS | hash in-memory=-335691773750, hash re-read=-335691773750, rows=61792 |
| 20 | partition parquet files hold all partition rows | PASS | rows on disk=60816 |
| 21 | deterministic: second end-to-end recomputation gives identical table | PASS | hash run1=-335691773750, hash run2=-335691773750 |

**Overall: ALL CHECKS PASSED** (21/21)

## Stage timings (seconds)

| Stage | Seconds |
|---|---:|
| 1-2 ingestion and timestamp normalisation | 10.0 |
| 3 event quality assessment | 23.5 |
| 4 prediction anchor extraction | 4.6 |
| 5-6 historical snapshots and feature registry evaluation | 44.3 |
| 7 purchase outcome labelling | 0.1 |
| 8 temporal partitioning | 3.9 |
| 9 leakage and integrity audit | 49.1 |
| 10 export and reproducibility | 8.7 |

## Split boundaries

* train/validation boundary: 2015-08-04 04:31:09 UTC
* validation/test boundary: 2015-08-26 05:32:00 UTC
* log ends: 2015-09-18 02:59:47 UTC

## Limitations

* Single-machine local Spark run; no cluster scaling was measured.
* Retailrocket has no sequence numbers: events sharing a millisecond cannot be ordered and are treated as unavailable.
* Anchors in the final 24h of the log are excluded because their outcome window is unobserved (right-censoring).
* Visitors/items can appear in several partitions (time-based, not entity-based split); history for later partitions legitimately includes earlier ones.
* Retailrocket visitor ids are cookie-like and may fragment one person across several ids; purchases by a different id of the same person are invisible to the target.
* Purged 24h guard bands before each split boundary are not part of any partition.
