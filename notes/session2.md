# Session 2 notes: streaming mechanics

Short reference of what we covered. The numbers below were measured in the lab: run it again to see them yourself.

## 1. Kafka in practice
| Question | Answer |
|---|---|
| Where does a message go? | `partition = hash(key) % number of partitions`. Same key, same partition. |
| What is ordered? | Only the messages of one partition. Use `key = user_id` for per-user logic. |
| What is an offset? | The position of a record in one partition. |
| Who remembers what was read? | A consumer group commits its offsets to Kafka. A Spark query keeps them in its **checkpoint** instead. |
| Consumer crashes after processing, before committing | The message is read again: **at-least-once**. The sink must accept duplicates (idempotent write, or dedup). |
| 3 partitions, 5 consumers in one group | 3 work, 2 are idle. More partitions = more parallelism, never more consumers than partitions. |
| Retention | Time or size based. A new consumer can replay history until it expires. |

## 2. Spark in five ideas
1. **Driver and executors**: your code runs on the driver, the work runs on executors (here: threads in one container).
2. **Lazy evaluation**: transformations (`select`, `filter`, `groupBy`) only build a plan. An **action** (`count`, `show`, `write`) runs it.
3. **Partitions and shuffle**: data is split in partitions. `groupBy` and joins move data between them (a **shuffle**), which is the expensive part.
4. **Spark UI** (http://localhost:4040): jobs, stages, and for streaming the batch duration and state size.
5. **Streaming = batch on a table that only grows**: each micro-batch runs the same query on the new rows.

Trap seen in the lab: with `foreachBatch`, the plan only runs if your function uses the DataFrame. A function that ignores it processes nothing (0 input rows). Use it, for example `df.count()`.

## 3. Event time, windows and the watermark
- **Event time** is when it happened (in the data). **Processing time** is when Spark sees it.
- A **window** groups events by event time: `F.window("event_time", "1 minute")`.
- **Watermark = latest event time seen - delay.** It only moves forward, and it is updated at the end of each micro-batch.

Worked example (window 1 minute, delay 1 minute), from lab 2:

| Batch | Events sent | Latest event time | Watermark after |
|---|---|---|---|
| 1 | 10:00:10, 10:00:50, 10:01:30 | 10:01:30 | 10:00:30 |
| 2 | 10:03:10 | 10:03:10 | 10:02:10 |
| 3 | 10:00:40 | 10:03:10 | 10:02:10 (event dropped) |
| 4 | 10:02:05 | 10:03:10 | 10:02:10 (event counted) |

**The rule.** An event up to the delay behind the latest event time is never dropped. Later than that, Spark compares the **end of the event's window** with the watermark:
- window ended before the watermark: the event is dropped (batch 3, window 10:00-10:01);
- window still open: the event is counted, even if its own time is before the watermark (batch 4, window 10:02-10:03).

The watermark does two jobs: it decides what is too late, and it lets Spark **forget state** (windows, dedup keys), so memory stays bounded.

## 4. Output modes
| Mode | Writes | With a watermark | Without a watermark |
|---|---|---|---|
| `append` | a row once it is final | window written only after the watermark passes its end, so results come late | **refused** for an aggregation |
| `update` | rows that changed in this batch | rows come right away, old windows are forgotten | allowed, state never cleaned |
| `complete` | the whole result, every batch | allowed | allowed, state never cleaned |

Rule of thumb: events and cleaned data go with `append`, live aggregates with `update`, small aggregates with `complete`.

## 5. Duplicates and state
`dropDuplicates` keeps one key per event it has seen.
- No watermark: the state grows forever (4 keys after 4 distinct events in the lab).
- Watermark + `event_time` in the key: old keys are forgotten (1 key at the end of the lab).
- Risk: a duplicate arriving later than the delay is no longer recognised.

**Checkpoint vs state.** The checkpoint folder holds the offsets, the query metadata and the state store files. Never share one between two queries. A cache (`df.cache()`) is something else: it speeds up reuse inside one application and is lost at the end (session 3).

## 6. Choosing the delay
Measured on the real stream (20 events per second, 1-minute windows):

| Late events | Delay | Dropped in 70 s | State rows |
|---|---|---|---|
| 3%, up to 4 min | 2 min | about 15 | about 13 |
| 30%, up to 5 min | 2 min | about 180 | about 15 |
| 30%, up to 5 min | 6 min | 0 | 30 to 35 |

A bigger delay drops less but keeps more state, uses more memory, and in `append` mode delays the results. Choose it from the real lateness of your data, and decide what a dropped event costs.

## 7. Check yourself
1. Key `u1` is sent to partition 2. Where do the next `u1` messages go?
2. Latest event time 10:20, delay 5 minutes. What is the watermark?
3. Same situation, 1-minute windows: an event stamped 10:17:30 arrives. Counted or dropped?
4. Why can `append` not be used on an aggregation without a watermark?
5. What happens to the state of `dropDuplicates(["event_id"])` without a watermark?
6. You increase the delay from 2 to 6 minutes. Name one gain and one cost.

<details>
<summary>Answers</summary>

1. Partition 2 as well (same key, same partition).
2. 10:15.
3. Counted: its window 10:17-10:18 ends after the watermark, so it is still open.
4. Spark never knows when a window is final, so it cannot write it once.
5. It grows forever, one key per event.
6. Gain: fewer events dropped. Cost: more state and memory, and later results in `append` mode.
</details>

## 8. Lab 2 recap
| Part | What you saw |
|---|---|
| A1 | `update` mode: watermark = latest event time - delay, old windows are forgotten |
| A2 | An event is dropped when its window is closed, counted when it is still open |
| A3 | `append` writes a window only after the watermark passes it, and is refused without a watermark |
| A4 | Dedup state is unbounded without a watermark |
| B | On the real stream, tuning the delay trades dropped rows against state |

If you changed the simulator with `LATE_RATE` and `LATE_MAX_SEC`, put it back: `docker compose --profile sim up -d simulator` in a terminal where those variables are not set.

## Next: session 3 (Tuesday 8 December, afternoon)
Storage and caches: where data lives, file formats and partitioning, Spark `cache()` and `persist()`, checkpoint vs cache vs state store, and a serving cache with Redis.
