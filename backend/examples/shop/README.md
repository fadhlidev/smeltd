# Shop example

A small project that loads orders into Postgres, reports on them in Excel,
and mails the team when the nightly run fails.

| File | What it does |
|---|---|
| `csv_to_pg.pipeline.yaml` | Reads `data/orders.csv`, totals each line, skips empty orders, sends unreadable lines to the log, loads the rest into `shop_orders` |
| `pg_to_excel.pipeline.yaml` | Sums `shop_orders` per day into `out/daily-<date>.xlsx` |
| `orders_to_lake.pipeline.yaml` | Copies `data/orders.csv` to `s3://smeltd/orders/orders.csv` through the storage `lake` |
| `nightly.workflow.yaml` | Checks the database, creates the table, runs both pipelines; on any failure mails `ALERT_TO` and stops |
| `connections/warehouse.yaml` | The Postgres connection; password from the secret `WAREHOUSE_PG` |
| `storages/lake.yaml` | The S3 login; key from the secret `LAKE_S3` |
| `env/dev.yaml` | Hosts and ports of the local test servers |

Run it against the local test servers:

```bash
# from the repository root
podman compose -f compose.test.yaml up -d postgres mailpit
cd backend/examples/shop
smeltd secret set WAREHOUSE_PG        # the password in compose.test.yaml
smeltd run nightly.workflow.yaml --env dev --project .
```

The report lands in `out/`. Mails sent on failure show up in Mailpit at
http://127.0.0.1:58025. The workflow is run end to end by the engine test
`examples_tests::shop_nightly_loads_reports_and_alerts`.
