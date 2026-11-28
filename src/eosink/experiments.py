from __future__ import annotations

import time

import pandas as pd

from eosink import consumer, sinks, stream

SINKS = [(sinks.NaiveAppend, False), (sinks.OffsetTable, False), (sinks.UpsertByEventId, True)]


def trial(sink_cls, unique: bool, n: int = 5_000, crash_rate: float = 0.1, crash_point: str = "before_ack",
          producer_dupes: float = 0.0, seed: int = 0) -> dict:
    r, con = stream.client(), sinks.pg()
    stream.reset(r)
    sinks.reset(con)
    if unique:
        sinks.make_unique(con)
    stream.produce(r, n, seed=seed, duplicate_share=producer_dupes)
    # the truth: one row per distinct event
    truth = {}
    for _, m in r.xrange(stream.STREAM):
        truth[m["event_id"]] = int(m["mb"])
    t = time.perf_counter()
    run = consumer.run(r, con, sink_cls(), "c1", crash_rate=crash_rate, crash_point=crash_point, seed=seed)
    secs = time.perf_counter() - t
    rows, distinct = con.execute("select count(*), count(distinct event_id) from usage_events").fetchone()
    total = con.execute("select coalesce(sum(mb), 0) from usage_by_subscriber").fetchone()[0]
    pending = r.xpending(stream.STREAM, stream.GROUP)["pending"]
    con.close()
    return {"sink": sink_cls.name, "events": len(truth), "rows_written": rows, "duplicate_rows": rows - distinct,
            "missing_events": len(truth) - distinct,
            "billed_mb_error_pct": round(100 * (float(total) / sum(truth.values()) - 1), 2),
            "crashes": run["crashes"], "left_pending": pending, "rows_per_s": round(run["messages_delivered"] / secs)}


def scenarios() -> dict[str, pd.DataFrame]:
    out = {}
    for title, kw in (("crash after writing, before acknowledging (10% of batches)", {"crash_point": "before_ack"}),
                      ("crash halfway through a batch (10% of batches)", {"crash_point": "mid_batch"}),
                      ("same crashes, and the producer also resent 3% of events",
                       {"crash_point": "before_ack", "producer_dupes": 0.03}),
                      ("acknowledge first, then write (10% of batches crash in between)", {"crash_point": "ack_first"}),
                      ("no crashes at all", {"crash_rate": 0.0})):
        out[title] = pd.DataFrame([trial(s, u, **kw) for s, u in SINKS])
    return out
