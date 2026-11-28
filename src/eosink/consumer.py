"""A consumer that reads, writes, then acknowledges, and can crash between any two of those."""
from __future__ import annotations

import random

from eosink.sinks import Crash
from eosink.stream import GROUP, STREAM


def run(r, con, sink, name: str, batch: int = 50, crash_rate: float = 0.0, crash_point: str = "before_ack",
        seed: int = 0, max_batches: int = 10_000) -> dict:
    """Process until the stream is drained. First reclaim anything a dead consumer left pending, then read new
    messages. A crash abandons the batch exactly where it happened; the loop then plays the restarted consumer."""
    rng = random.Random(seed)
    crashes = batches = delivered = 0
    while batches < max_batches:
        # messages delivered to a consumer that died and were never acknowledged
        _, claimed, _ = r.xautoclaim(STREAM, GROUP, name, min_idle_time=0, start_id="0-0", count=batch)
        msgs = claimed or (r.xreadgroup(GROUP, name, {STREAM: ">"}, count=batch) or [[None, []]])[0][1]
        if not msgs:
            break
        batches += 1
        delivered += len(msgs)
        try:
            if crash_point == "ack_first":
                # acknowledge on receipt, then write: a crash in between loses the batch for good
                r.xack(STREAM, GROUP, *[sid for sid, _ in msgs])
                if rng.random() < crash_rate:
                    raise Crash
                sink.write(con, msgs)
                continue
            if crash_point == "mid_batch" and rng.random() < crash_rate:
                half = msgs[: len(msgs) // 2]
                sink.write(con, half)  # half the batch committed, then the process dies
                raise Crash
            sink.write(con, msgs)
            if crash_point == "before_ack" and rng.random() < crash_rate:
                raise Crash  # written and committed, never acknowledged
            r.xack(STREAM, GROUP, *[sid for sid, _ in msgs])
        except Crash:
            crashes += 1
            con.rollback()
    return {"batches": batches, "messages_delivered": delivered, "crashes": crashes}
