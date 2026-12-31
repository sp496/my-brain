# Lakeflow pipelines

A pipeline is a set of table definitions that Databricks runs as one unit. I say what each table should contain. Databricks works out how to build it and keep it up to date.

## Pipeline or job?

| | Job | Pipeline |
|---|---|---|
| I define | Tasks and their order | Tables and how each is calculated |
| Good for | Schedules, if/else, loops, mixed work | Keeping tables up to date, quality checks |
| Order of steps | I set it | Worked out from which table reads which |

- A job can contain a pipeline, as a pipeline task. A pipeline can't contain a job.
- **Quick test:** is the result a table that should stay up to date as its source changes? Then use a pipeline. Is it an action, such as an email, an API call or a file export? Then use a job.
- Pipelines aren't only for ingestion. They also clean, join and total.

## The same work, two ways

Notebooks, run in order by a job:

```python
# Notebook 1
last = spark.sql("SELECT max(order_time) FROM orders_clean").first()[0]
new = spark.table("orders_raw").filter(F.col("order_time") > last)
new.filter("quantity > 0").write.mode("append").saveAsTable("orders_clean")

# Notebook 2
(spark.table("orders_clean").groupBy("order_date")
    .agg(F.sum("net_amount").alias("total"))
    .write.mode("overwrite").saveAsTable("daily_sales"))
```

Pipeline:

```sql
CREATE OR REFRESH STREAMING TABLE orders_clean (
  CONSTRAINT valid_quantity EXPECT (quantity > 0) ON VIOLATION DROP ROW
)
AS SELECT * FROM STREAM(orders_raw);

CREATE OR REFRESH MATERIALIZED VIEW daily_sales
AS SELECT order_date, sum(net_amount) AS total
FROM orders_clean
GROUP BY order_date;
```

| Work | Notebook | Pipeline |
|---|---|---|
| Find new rows | `max(order_time)` and a filter | `STREAM(...)` |
| Drop bad rows | `.filter(...)` | `EXPECT ... DROP ROW` |
| Update totals | `overwrite` | Materialized view |
| Run in order | Set in the job | Worked out automatically |

## Related

- [Streaming tables](streaming-tables.md)
- [Materialized views](materialized-views.md)
- [Finding new rows](finding-new-rows.md)

## Sources

- [Pipeline concepts](https://docs.databricks.com/aws/en/ldp/concepts/)
- [Pipeline task for jobs](https://docs.databricks.com/aws/en/jobs/tasks/pipeline)
- [Run pipelines in a workflow](https://docs.databricks.com/aws/en/ldp/workflows)
