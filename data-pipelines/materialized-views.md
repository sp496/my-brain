# Materialized views

A materialized view is a query whose result is saved, then brought up to date each time it's refreshed. In one line: **"What's the right answer now? Work it out."**

```sql
CREATE OR REFRESH MATERIALIZED VIEW daily_sales
AS SELECT order_date, sum(net_amount) AS total
FROM orders_clean
GROUP BY order_date;
```

## Compared with a view and a table

| | Normal view | Materialized view | Table I write myself |
|---|---|---|---|
| Stored | Only the query | The query and its result | Only the result |
| Reading it | Runs the query each time | Reads the saved result | Reads the saved result |
| Kept up to date by | Always current | The refresh | My own code |

It's only as fresh as its last refresh. If it ran at 2 am, orders from 9 am aren't in it.

## Compared with a streaming table

| | Streaming table | Materialized view |
|---|---|---|
| An old row is corrected in the source | Fails, or ignores it | Result is corrected |
| The source is overwritten in full | Fails | Fine |
| New rows only | Good fit | Works |
| Totals and joins that must be right | Risky | Good fit |

It can sometimes process only what changed instead of recalculating everything. That needs serverless compute.

For a full comparison by type of source, see [which one for which source](finding-new-rows.md#which-one-for-which-source).

## Sources

- [Pipeline concepts](https://docs.databricks.com/aws/en/ldp/concepts/)
- [Streaming tables](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables)
