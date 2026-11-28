# exactly-once-idempotent-sink

Streams deliver messages *at least once*. A consumer that crashes after writing but before acknowledging gets
the same messages again after the restart. "Exactly once" in practice means making the write safe to repeat.
This repo shows what each common approach does to a billing table when consumers crash at the worst moments.

The tracker listed Kafka; this uses Redis Streams with a consumer group, which has the same delivery model:
unacknowledged messages stay pending and are claimed by the next consumer (`XAUTOCLAIM`). The sink is Postgres,
with an event table and a running total of megabytes per subscriber, the number a bill would be built from.

## The three sinks

| sink | how it writes |
|---|---|
| plain insert | `INSERT` the batch, add to the totals, commit, then `XACK` |
| stream ids recorded in the same transaction | record each stream message id in a `processed` table in the same transaction as the write, and skip ids already there |
| idempotent upsert | `event_id` is the primary key; `INSERT … ON CONFLICT DO NOTHING RETURNING`, and only the rows actually inserted add to the totals, in the same transaction |

## Results

`python -m eosink` (needs `REDIS_URL` and `DATABASE_URL`). 5,000 usage events in batches of 50; in each crash
scenario 5 of the 105 batches crash.

| scenario | plain insert | stream ids in the transaction | idempotent upsert |
|---|---|---|---|
| crash after the write, before the ack | 250 duplicate rows, billed **+4.66%** | exact | exact |
| crash halfway through a batch | 125 duplicates, **+2.36%** | exact | exact |
| same crashes, *and* the producer resent 3% of events | 403 duplicates, **+7.98%** | 153 duplicates, **+3.05%** | exact |
| acknowledge first, then write | 250 events **lost, −4.98%** | lost, −4.98% | lost, −4.98% |
| no crashes | exact | exact | exact |
| rows per second (no crashes) | 13,458 | 6,006 | 7,523 |

- **A plain insert double-bills every redelivered batch.** Nothing fails, the job looks healthy, and the bill is
  4.7% too high.
- **Recording stream ids in the transaction stops redeliveries but not resends.** When the producer retries
  after a timeout, the same event lands on the stream twice with *two different stream ids*. Only a key that
  belongs to the event itself (`event_id`) catches both. This is why the key should come from the business
  event, not the transport.
- **Deduplication can't bring back what was acknowledged and never written.** Acknowledging on receipt turns
  at-least-once into at-most-once. No sink can fix it: 250 events are simply gone, and the bill is 5% short.
  Acknowledge only after the write commits.
- **Writing the totals in the same transaction matters.** The idempotent upsert only adds to the running total
  for rows `RETURNING` says were new. A separate step that summed "this batch" would double-count again.
- **Safety costs throughput.** Checking each row roughly halves the rate here (row-by-row statements). Batching
  the dedup check, for example by staging the batch and inserting with one `INSERT … SELECT … ON CONFLICT`,
  would claw most of it back.

## Layout

```
src/eosink/stream.py       Redis stream, consumer group, producer (with optional resends)
src/eosink/sinks.py        the three Postgres sinks
src/eosink/consumer.py     reclaim pending, read, write, ack, with crashes at chosen points
src/eosink/experiments.py  the scenarios above
tests/                     pytest (needs REDIS_URL and TEST_DATABASE_URL)
```

## Run

```
pip install -r requirements.txt
export REDIS_URL=redis://localhost:6379/0
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
PYTHONPATH=src python -m eosink
REDIS_URL=$REDIS_URL TEST_DATABASE_URL=$DATABASE_URL pytest -q
```

CI runs the tests against Redis 7 and Postgres 16 service containers.

## Limits

One consumer at a time plays the restarted consumer; with several in parallel the same rules hold, but the
totals would also need row locks or a single writer per subscriber. Throughput numbers are from one 2-core cloud VM.
