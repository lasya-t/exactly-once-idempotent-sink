"""Needs Redis and Postgres: set REDIS_URL and TEST_DATABASE_URL."""
import os

import pytest

from eosink import sinks
from eosink.experiments import trial

pytestmark = pytest.mark.skipif(not (os.getenv("REDIS_URL") and os.getenv("TEST_DATABASE_URL")),
                                reason="REDIS_URL and TEST_DATABASE_URL not set")


def test_plain_insert_duplicates_after_a_crash_before_ack():
    t = trial(sinks.NaiveAppend, False, n=3000, crash_rate=0.2)
    assert t["crashes"] > 0 and t["duplicate_rows"] > 0 and t["billed_mb_error_pct"] > 0


@pytest.mark.parametrize("cls,unique", [(sinks.OffsetTable, False), (sinks.UpsertByEventId, True)])
def test_both_dedup_sinks_survive_redelivery(cls, unique):
    for point in ("before_ack", "mid_batch"):
        t = trial(cls, unique, n=3000, crash_rate=0.2, crash_point=point)
        assert t["duplicate_rows"] == 0 and t["missing_events"] == 0 and t["left_pending"] == 0


def test_only_event_id_handles_producer_resends():
    off = trial(sinks.OffsetTable, False, n=3000, crash_rate=0.2, producer_dupes=0.05)
    ev = trial(sinks.UpsertByEventId, True, n=3000, crash_rate=0.2, producer_dupes=0.05)
    assert off["duplicate_rows"] > 0 and ev["duplicate_rows"] == 0


def test_ack_first_loses_events():
    t = trial(sinks.UpsertByEventId, True, n=3000, crash_rate=0.2, crash_point="ack_first")
    assert t["missing_events"] > 0 and t["duplicate_rows"] == 0
