# Finding new rows (incremental loading)

How a load decides which rows it hasn't processed yet.

| Method | Late rows | Overlapping loads | Works with a full load |
|---|---|---|---|
| Business time (`order_time`) | Missed | Can miss rows | No |
| Load time (`load_time`) | OK | Can miss rows | No |
| Stream checkpoint | OK | OK | No |

## Why business time misses rows

Order A5 is placed at 11 pm but reaches the table the next day, after A6 has loaded. A filter for "later than the last `order_time`" skips A5, and nothing reports an error.

## Why load time is better, but not perfect

- **Overlapping loads:** load X stamps rows 10:00 and finishes at 10:10. Load Y stamps 10:05 and finishes at 10:06. A job at 10:07 takes Y and saves 10:05. X's rows are never picked up.
- **Equal timestamps:** `>` can skip rows, and `>=` can load them twice.
- **First run:** the target is empty, so the last time is null and the filter returns nothing.

A checkpoint avoids these because it follows the order in which writes finished, not a value in the row.

None of these work with a full load, because every row is rewritten each day and everything looks new.

## Which one for which source

| How the source behaves | Use | Why |
|---|---|---|
| Only ever adds rows | [Streaming table](streaming-tables.md) | Loads just what's new |
| Overwritten in full, current values are enough | [Materialized view](materialized-views.md) | Works out the right answer from the current data |
| Overwritten in full, history is needed | AUTO CDC FROM SNAPSHOT | Compares each full copy with the last one |
| Sends inserts, updates and deletes | AUTO CDC | Applies the changes |

## Keeping history from full copies

AUTO CDC FROM SNAPSHOT compares one full copy with the next, using a key, and works out the inserts, updates and deletes:

```sql
CREATE OR REFRESH STREAMING TABLE customers_history;

CREATE FLOW customers_flow AS
AUTO CDC INTO customers_history
FROM SNAPSHOT (SELECT * FROM raw_customers)
KEYS (customer_id)
STORED AS SCD TYPE 2;
```

SCD Type 1 keeps only the latest value. SCD Type 2 keeps the history.

## Sources

- [Change data capture and snapshots](https://docs.databricks.com/aws/en/data-engineering/what-is-cdc)
- [CREATE FLOW syntax](https://docs.databricks.com/aws/en/ldp/developer/ldp-sql-ref-create-flow)
- The load time section is worked out by reasoning, not taken from a docs page.
