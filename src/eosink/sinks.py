"""Three ways to write the events to Postgres."""
from __future__ import annotations

import os

import psycopg

DEFAULT_DSN = "postgresql://postgres@/postgres?host=/tmp/pg&port=5433"


def pg() -> psycopg.Connection:
    return psycopg.connect(os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL") or DEFAULT_DSN)


def reset(con) -> None:
    con.execute("drop table if exists usage_events, usage_by_subscriber, processed")
    con.execute("create table usage_events (event_id text, subscriber int, mb int, stream_id text)")
    con.execute("create table usage_by_subscriber (subscriber int primary key, mb bigint not null)")
    con.commit()


class Crash(Exception):
    pass


class NaiveAppend:
    """INSERT every message, then XACK. A crash between the two means the messages are delivered again."""
    name = "plain insert"

    def write(self, con, msgs):
        with con.cursor() as cur:
            cur.executemany("insert into usage_events values (%s, %s, %s, %s)",
                            [(m["event_id"], int(m["subscriber"]), int(m["mb"]), sid) for sid, m in msgs])
            cur.executemany("""insert into usage_by_subscriber values (%s, %s)
                               on conflict (subscriber) do update set mb = usage_by_subscriber.mb + excluded.mb""",
                            [(int(m["subscriber"]), int(m["mb"])) for _, m in msgs])
        con.commit()


class UpsertByEventId(NaiveAppend):
    """The event table has a unique event_id and new rows are inserted with ON CONFLICT DO NOTHING; the running
    total is only increased for events that were actually new, in the same transaction."""
    name = "idempotent upsert"

    def write(self, con, msgs):
        with con.cursor() as cur:
            new = []
            for sid, m in msgs:
                cur.execute("insert into usage_events values (%s, %s, %s, %s) on conflict (event_id) do nothing "
                            "returning subscriber, mb", (m["event_id"], int(m["subscriber"]), int(m["mb"]), sid))
                new += cur.fetchall()
            cur.executemany("""insert into usage_by_subscriber values (%s, %s)
                               on conflict (subscriber) do update set mb = usage_by_subscriber.mb + excluded.mb""",
                            new)
        con.commit()


class OffsetTable(NaiveAppend):
    """Record each stream message id in the same transaction as the write, and skip ids already recorded.
    This stops redeliveries, but a producer that sent the same event twice created two different stream ids."""
    name = "stream ids recorded in the same transaction"

    def write(self, con, msgs):
        with con.cursor() as cur:
            cur.execute("create table if not exists processed (stream_id text primary key)")
            fresh = []
            for sid, m in msgs:
                cur.execute("insert into processed values (%s) on conflict do nothing returning stream_id", (sid,))
                if cur.fetchone():
                    fresh.append((sid, m))
            cur.executemany("insert into usage_events values (%s, %s, %s, %s)",
                            [(m["event_id"], int(m["subscriber"]), int(m["mb"]), sid) for sid, m in fresh])
            cur.executemany("""insert into usage_by_subscriber values (%s, %s)
                               on conflict (subscriber) do update set mb = usage_by_subscriber.mb + excluded.mb""",
                            [(int(m["subscriber"]), int(m["mb"])) for _, m in fresh])
        con.commit()


def make_unique(con):
    con.execute("alter table usage_events add primary key (event_id)")
    con.commit()
