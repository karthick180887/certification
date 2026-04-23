# PySpark Compilation Assignment — RDD, DataFrame & Streaming

A hands-on assignment covering the three core PySpark APIs through a single
e-commerce sales dataset. Contains **22 tasks** across three sections.

## Files

| File | Purpose |
|---|---|
| `sales_data.csv` | 50 transactional sales records (16 columns) — used by RDD & DataFrame tasks |
| `stream_logs.json` | 15 line-delimited JSON event logs — used by streaming tasks |
| `pyspark_tasks.py` | Fully solved reference implementation of all 22 tasks |

## How to run

```bash
# Make sure PySpark is installed
pip install pyspark==3.5.0

# Place all three files in the same directory, then
spark-submit pyspark_tasks.py
```

Streaming tasks (18–22) are commented out in `__main__` by default. Uncomment
one at a time — each starts its own streaming query that blocks for ~20 seconds.

---

## Section A — RDD Tasks (1–7)

1. **Total orders** — Count records using `rdd.count()` after skipping the header.
2. **Unique customers** — Use `map` + `distinct` on `customer_id`.
3. **Orders per category** — Classic `map` → `reduceByKey` pattern.
4. **Revenue per category** — Compute `qty * price * (1 - discount/100)` per row, reduce by category, sort descending.
5. **Top-3 customers by spend** — Use `takeOrdered` on a reduced `(customer, revenue)` pair RDD.
6. **Cancelled vs returned orders** — Use `filter` on the status column.
7. **Payment-method word count** — Classic `flatMap` → `map` → `reduceByKey` pipeline.

## Section B — DataFrame Tasks (8–17)

8.  **Schema & preview** — `printSchema()` and `show(5)` after loading with a declared schema.
9.  **Status counts** — `groupBy("status").count()` ordered descending.
10. **Revenue & AOV per category** — Filter delivered orders, aggregate `sum`, `avg`, `count`.
11. **Top-5 cities by revenue** — Group by city/state, sort, limit.
12. **Customer lifetime value** — Group by customer, sum revenue, sort top-10.
13. **Rank products within category** — `dense_rank()` over a `Window.partitionBy("category")`.
14. **Monthly revenue trend** — Derive `order_month` with `date_format`, then aggregate.
15. **Order-value buckets** — Use `F.when(...).otherwise(...)` to bucket revenue into Low/Medium/High.
16. **Same-day multi-item pairs** — Self-join on `(customer_id, order_date)` with `order_id < order_id`.
17. **Spark SQL** — Register temp view and write a SQL query for average discount per payment method.

## Section C — Structured Streaming Tasks (18–22)

18. **Basic file stream** — `readStream.json(...)` → console sink in append mode.
19. **Event counts** — Stateful aggregation `groupBy("event").count()` in complete mode.
20. **Failed-login filter** — Filter stream on `event='login' AND status='failed'`.
21. **Windowed aggregation** — 1-minute tumbling windows with a 30-second watermark.
22. **Fault-tolerant Parquet sink** — Write the checkout-event stream to Parquet with a checkpoint location.

---

## Scoring rubric (suggested)

| Section | Tasks | Weight |
|---|---|---|
| RDD           | 7  | 30% |
| DataFrame     | 10 | 45% |
| Streaming     | 5  | 25% |
| **Total**     | **22** | **100%** |
