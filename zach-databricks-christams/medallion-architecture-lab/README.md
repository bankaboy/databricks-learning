# Yahoo Finance stock bars with Spark and Delta Lake

## What is medallion architecture?

Medallion architecture organizes data into three layers. Each layer has a different job: keep a copy of what arrived, make the data reliable, then shape it for a specific use. In this lab, each layer writes to managed Delta tables in Databricks.

![Yahoo Finance data flows into Bronze snapshots, then Silver daily bars, then Gold monthly summaries.](docs/images/medallion-flow.svg)

| Layer | What it does in this lab |
| --- | --- |
| **Bronze: capture** | Fetch daily bars from Yahoo Finance and store one snapshot per ticker in the batch. Keep the batch ID so you can replay the same input later without fetching it again. |
| **Silver: clean and validate** | Parse the snapshots into daily rows, remove exact duplicates, and check dates, prices, and volume. Valid bars go into Silver; rejected rows go into a separate quarantine table with a reason. |
| **Gold: summarize** | Roll up the accepted daily bars by ticker and month. Use the resulting table to compare observed trading sessions, price ranges, trading volume, and the change from the first available close to the last. |

For example, a daily bar that passes validation contributes to the monthly summary. The lab’s optional test bar has negative volume, so Silver records it in quarantine and Gold never sees it.

![A valid AAPL bar goes to Silver and contributes to Gold; the negative-volume test bar goes to quarantine.](docs/images/silver-quality-check.svg)

[Databricks guide to medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)

## Run on Databricks Free Edition

New to Databricks? [Sign up for Databricks Free Edition](https://signup.databricks.com/?provider=DB_FREE_TIER&utm_source=github&utm_medium=video&utm_campaign=DataExpert) to run this lab in your own workspace.

Bronze downloads daily bars from Yahoo Finance on Databricks serverless compute. It needs `yfinance` and outbound access to Yahoo. [Free Edition limits outbound access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), and Yahoo can throttle requests.

1. Open this repo in a Databricks Git folder. If you are setting up the files individually, [import Bronze, Silver, and Gold as notebooks](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) and keep [`fetch_yahoo.py`](fetch_yahoo.py) in the same folder as a [Python workspace file](https://docs.databricks.com/aws/en/files/workspace-modules).
2. Select **Serverless** compute. In Bronze's [Environment pane](https://docs.databricks.com/aws/en/compute/serverless/dependencies), add `yfinance==1.9.0` under **Dependencies** and click **Apply**. Silver and Gold don't need this dependency.
3. Run the first Python cell in each notebook to show its widgets. Use the same `catalog`, `schema`, and `prefix` throughout. The defaults are the active catalog and schema and the prefix `stock_lab`. Choose a Unity Catalog schema where you can create tables, and use a unique prefix if you share the schema.
4. Run the notebooks in order:

| Notebook | What to do | Managed Delta tables |
| --- | --- | --- |
| [Bronze](01_bronze.py) | Run all cells to fetch Yahoo Finance data. Copy the printed batch ID. | `<prefix>_bronze` |
| [Silver](02_silver.py) | Paste that ID into `batch_id` and run all cells to validate the bars, quarantine rejects, and merge valid rows. | `<prefix>_silver`, `<prefix>_quarantine` |
| [Gold](03_gold.py) | Run all cells to rebuild the monthly summary from Silver. | `<prefix>_gold_monthly` |

Bronze defaults to AAPL, MSFT, and NVDA over the last 90 calendar days, excluding the current New York date. Edit `symbols` to change the comma-separated ticker list. For a fixed range, set `start` to `2025-01-27` and `end` to `2025-02-08` (exclusive). The downloader uses `Close` without yfinance's automatic OHLC adjustment.

To replay a snapshot, rerun Silver with the same `batch_id`, then rerun Gold. You don't need another Yahoo request. Silver keeps one row per source, ticker, interval, and date. Replaying an older batch can restore older values for overlapping keys. Silver reports tickers with no accepted bars but does not check market-calendar coverage. By default, it also quarantines a test row with negative volume and shows that Delta rejects a direct invalid write. Set `inject_bad_bar` to `no` to skip both demos.

Gold reports observed session count, price range, total volume, and the percentage change from the first to the last available close in each month. A month can be partial, and the price change excludes dividends.

Check the [yfinance usage notice](https://pypi.org/project/yfinance/) and Yahoo's terms before sharing the data.

## Compare file layouts (optional)

In Silver, set `run_storage_lab` to `yes` and rerun the notebook. It drops and rebuilds `<prefix>_bench_plain` and `<prefix>_bench_month` using the selected batch's accepted bars. Use a dedicated lab prefix.

Compare active file counts and bytes before and after `OPTIMIZE`, then inspect the physical plans for the same month filter on both layouts. The notebook checks that the layouts contain identical rows. Automatic compaction can leave `OPTIMIZE` with nothing to merge. If your workspace does not allow `OPTIMIZE`, leave the exercise off.

References: [Delta constraints](https://docs.databricks.com/aws/en/tables/constraints) and [`OPTIMIZE`](https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize).
