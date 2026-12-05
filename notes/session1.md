# Session 1 notes: from processing to use cases

Short reference of what we covered. It does not replace the lab: run it again if something is unclear.

## 1. The big picture
One pipeline, many consumers:

```
simulator -> Kafka -> Spark Structured Streaming -> Delta (Bronze/Silver/Gold) -> dashboard | API | alerts | ML
```

Each consumer decides the latency, the format and the guarantees. Spark does the processing, it is not where applications read from.

## 2. Kafka in one table
| Concept | Remember | Why it matters |
|---|---|---|
| Partition + key | Order is guaranteed only inside one partition | Per-user logic needs `key = user_id` |
| Consumer group | Each group reads the whole topic once | Spark and the alert service read independently |
| Consumers vs partitions | Max one consumer per partition in a group | 3 partitions and 5 consumers: 3 work, 2 idle |
| Offset | A record's position in a partition | Recovery and replay (Spark keeps its own in the checkpoint) |
| Retention | Time or size based, not "read" based | A late consumer can still catch up |
| Delivery | Default is at-least-once | Crash before commit = message read again, so duplicates are possible |

## 3. Structured Streaming in 5 steps
A stream is a table that only grows. You write a normal DataFrame query, Spark re-runs it on each new batch of rows.

1. **Table**: every Kafka event is a new row.
2. **Read and parse**: `readStream.format("kafka")`, then `from_json(col("value").cast("string"), schema)`. Malformed JSON gives null columns.
3. **Clean**: filter nulls, `withWatermark`, `dropDuplicates` (see section 4).
4. **Write**: sink + output mode (see section 5).
5. **Run**: `checkpointLocation` stores offsets and state so the query restarts where it stopped. Never share one between two queries, never delete it casually.

## 4. Event time and watermark
- **Event time**: when it happened, inside the data. **Processing time**: when Spark sees it. Events arrive late and out of order, so we aggregate on event time.
- **Watermark** = latest event time seen minus the allowed delay. It only moves forward.

```
latest event seen: 10:10       delay: 2 minutes       watermark = 10:08
an event stamped 10:05 arrives -> too late if its window already ended before 10:08
```

Precisely: an event up to the delay behind the latest event time is never dropped. Later than that, a windowed aggregation still counts it while its window is open, and drops it once the window ended before the watermark (session 2 shows this in a lab).

It does two jobs: it decides what is too late, and it lets Spark **forget old state** (aggregates, dedup keys), so memory does not grow forever.

`dropDuplicates(["event_id", "event_time"])`: `event_time` must be in the key, otherwise Spark cannot know when a key can be forgotten.

## 5. Output modes
| Mode | Writes | Typical use |
|---|---|---|
| `append` | only new rows, once they are final | events, cleaned data |
| `update` | only the rows that changed | aggregates (our 1-minute KPI) |
| `complete` | the whole result every time | small aggregates |

An aggregation without a watermark cannot use `append`: Spark never knows when a row is final. `update` and `complete` work without one.

## 6. Where the results go
| Sink | Latency | Consumer | Lab example |
|---|---|---|---|
| Delta / Parquet files | minutes | BI, ML training, archive | Silver clicks table |
| Kafka topic | ms to seconds | alerts, other teams | `alerts` topic |
| JDBC (Postgres) | seconds | dashboards, apps | `revenue_per_minute` |
| Redis / Cassandra | milliseconds | APIs | (session 5) |
| `foreachBatch` | custom | anything else | upsert into Postgres |

Decision grid for your architecture document: how fast? what if a record is duplicated? who reads it? how much data? will we replay it?

## 7. Lab 1 recap
| Step | What you build |
|---|---|
| 1-2 | Stack up, simulator running, messages in `clicks` |
| 3 | Parse JSON (about 1 message in 100 is malformed on purpose) |
| 4 | Clean + watermark + dedup |
| 5 | Silver table in Delta |
| 6 | 1-minute revenue KPI to Postgres (`foreachBatch`) |
| 7 | High-value orders (over 1500 EUR) to the `alerts` topic |
| 8 | Spark SQL on Silver |

Common errors: `'ellipsis' object has no attribute ...` means a TODO is still `...`. A checkpoint error after changing a query: `reset_lab(spark)`, then re-run from step 1. `Nothing in ...`: the simulator is not running.

## 8. Check yourself
1. A topic has 3 partitions and a group has 5 consumers. How many read data?
2. What does Kafka guarantee about order?
3. A consumer crashes after processing but before committing. What happens?
4. What does the checkpoint contain?
5. You aggregate with `groupBy` and no watermark. Which output mode is not allowed?
6. Latest event time is 10:20, delay is 5 minutes, windows are 1 minute. Is an event stamped 10:12 counted?

<details>
<summary>Answers</summary>

1. 3 (the 2 others are idle).
2. Order inside a partition only. Same key, same partition.
3. The message is processed again (at-least-once), so the sink must tolerate duplicates.
4. Offsets and state, so the query restarts where it stopped.
5. `append`.
6. No: the watermark is 10:15 and its window (10:12-10:13) ended before it, so it is dropped.
</details>

## 9. Homework
- Extend the lab with a second consumer.
- Write 5 lines: which latency and which guarantee you chose, and why.
- Team names (3-4 people) if you have not sent them yet.

## Next: session 2 (Tuesday 8 December, morning)
Kafka in practice (keys, offsets, at-least-once), Spark essentials, then event time, watermark and output modes in depth with a hands-on lab.
