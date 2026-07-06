# Workflow Design

The pipeline is orchestrated as a single **Databricks Workflow (Job)** with six sequential notebook tasks running on serverless compute.

![Workflow success](screenshots/workflow_success.png)

## Task graph

```
00_setup
   |
   v
01_generate_fake_data
   |
   v
02_ingest_bronze
   |
   v
03_merge_to_silver
   |
   v
04_build_gold_tables
   |
   v
05_data_quality_checks
```

| Task | Notebook | Type | Depends on |
|---|---|---|---|
| `00_setup` | `00_setup` | Python | — |
| `01_generate_fake_data` | `01_generate_fake_data` | Python | `00_setup` |
| `02_ingest_bronze` | `02_ingest_bronze` | Python | `01_generate_fake_data` |
| `03_merge_to_silver` | `03_merge_to_silver` | Python | `02_ingest_bronze` |
| `04_build_gold_tables` | `04_build_gold_tables` | SQL | `03_merge_to_silver` |
| `05_data_quality_checks` | `05_data_quality_checks` | SQL | `04_build_gold_tables` |

All tasks use **Serverless** compute. The `batch_id` widget defaults to `ALL`, so the job processes all four batches in order.

## Why sequential

Each layer strictly depends on the previous one: Bronze needs the generated files, Silver needs Bronze, Gold needs Silver, and DQ needs Gold. Free Edition also favours light, sequential jobs over heavy parallelism. Explicit task dependencies guarantee correct ordering (without them, tasks could start in parallel and fail on missing tables).

## Idempotency

The whole job is safe to re-run and produces identical results:

- Bronze deletes-then-appends by `_batch_id`.
- Silver merges (products/orders) converge; SCD2 (customers) truncates and rebuilds on a full run; append tables delete-then-append by batch.
- Gold uses `CREATE OR REPLACE TABLE`.
- `dq_results` is truncated at the start of the DQ run.

## Latest run

Status **Succeeded**, total duration ~11 minutes, all six tasks green.

## Building the job

1. **Jobs & Pipelines → Create job**.
2. Add one notebook task per notebook above; set each task's **Depends on** to the previous task.
3. Set compute to **Serverless** for every task.
4. **Run now** and confirm the DAG turns green top-to-bottom.
