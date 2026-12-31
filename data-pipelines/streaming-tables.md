# Streaming tables

A streaming table remembers what it has already loaded, so each run adds only the new rows. In one line: **"What's new? Add it."**

It doesn't have to run all day. It can run once a night, like any other job.

```sql
CREATE OR REFRESH STREAMING TABLE orders_clean
AS SELECT * FROM STREAM(orders_raw);
```

## How it knows what's new

It doesn't look at dates, and it doesn't compare rows. It reads the source table's log from where it stopped last time.

1. Every write to a Delta table creates a new version. The log entry names the files that write added.
2. The stream keeps a bookmark, called a **checkpoint**: "I've read up to version 2."
3. On the next run it asks the log what came after version 2, and opens only those files.
4. It moves the bookmark forward.

```text
Version 1:  added file_a   (A1, A2)
Version 2:  added file_b   (A3)      <- bookmark
Version 3:  added file_c   (A4)      <- only this is read next
```

So "new" means **written since I last looked**, not "has a later date". In a pipeline, Databricks manages the checkpoint. For files, Auto Loader's checkpoint keeps a list of the files it has found.

## What the bookmark explains

These all follow from the one idea above:

| What happens | Why |
|---|---|
| A late order is still picked up | It was written after the bookmark, whatever its date |
| Overwriting the source makes the stream fail | It relies on everything before the bookmark staying the same |
| Updating or deleting source rows also makes it fail | Same reason. `skipChangeCommits` avoids the error by ignoring those changes |
| Deleting the checkpoint rereads the whole source | The bookmark is gone, so everything looks new |
| A row written twice is loaded twice | It tracks writes, not duplicates |

## It never goes back to old rows

- **Changed query:** only rows that arrive afterwards use it. Old rows need a full refresh.
- **Joins:** if a customer moves city, rows already joined keep the old city.

## When to use it

When the source only ever adds rows: files landing in a folder, Kafka, logs, clicks. For other sources, see [which one for which source](finding-new-rows.md#which-one-for-which-source).

## Sources

- [Streaming tables](https://docs.databricks.com/aws/en/ldp/concepts/streaming-tables)
- [Delta table streaming reads and writes](https://docs.databricks.com/aws/en/structured-streaming/delta-lake)
- [Structured Streaming checkpoints](https://docs.databricks.com/aws/en/structured-streaming/checkpoints)
- [How the transaction log works](https://docs.databricks.com/aws/en/lakehouse/acid)
