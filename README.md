# Cartomancer: a PySpark pipeline for purchase prediction

A Spark pipeline that turns 2.76 million online shop events into a table ready for machine learning. The question it prepares for: **when someone first puts an item in their cart, will they buy it within 24 hours?**

The hard part is not letting the future slip into the data. A model that has seen even a few seconds past the moment of prediction looks brilliant in testing and fails in use. This pipeline is built to prevent that, and then tries to prove itself wrong.

| | |
|---|---|
| Raw events | 2,756,101 |
| First add-to-carts | 62,025 |
| Rows in the final table | 61,792 |
| Features per row | 45 |
| Bought within 24 hours | 29.8% |

![The table split by time into training, validation and test, with a 24-hour gap between them](reports/split-by-time.png)

## How it keeps the future out

- Every feature stops one millisecond before the moment of prediction. Events that share that exact millisecond are left out too, because the log can't say which came first.
- The table is split by time, not at random, with a 24-hour gap between training, validation and test.
- 233 carts from the last day of the log are dropped. Nobody can know yet whether those people bought.

## How it checks itself

21 checks run at the end. The three that matter most:

1. **Recount by hand.** 38 features are recalculated a slower, simpler way for about 10% of rows. No differences.
2. **Delete the future.** All events after a cutoff are removed and the features rebuilt. Nothing changes.
3. **Run it twice.** Both runs give an identical table.

The full output is in [`reports/validation_report.md`](reports/validation_report.md), and every feature is described in [`reports/feature_dictionary.md`](reports/feature_dictionary.md).

## Run it

You need Python 3.10 to 3.12, Java 17 and about 4 GB of free memory.

1. Download `events.csv` from the [Retailrocket dataset](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset) and put it in `data/`.
2. Install and run:

```bash
pip install -r requirements.txt
```

```bash
python -m src.pipeline_runner
```

It took about two and a half minutes on two processor cores. Add `--skip-heavy-audit` for a quicker run.

The tests use small made-up examples, so they need no download:

```bash
python -m pytest
```

## Layout

| Folder | Contents |
|---|---|
| `src/ingestion` | Reads and cleans the log |
| `src/temporal` | Finds the moment of prediction for each visitor and item |
| `src/features` | The list of features, and the engine that computes them |
| `src/labelling` | Works out who bought |
| `src/partitioning` | Splits by time |
| `src/quality` | The 21 checks and the reports |

## Limits

- No model is trained here. This is the table a model would learn from.
- It has only run on one computer, not a cluster.
- Visitor numbers work like cookies, so one person on two devices counts as two people.
