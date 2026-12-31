"""Private pilot store. Use a dedicated database, independent of the ERP."""
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from threading import RLock

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS qc_aliases (id SERIAL PRIMARY KEY, phrase TEXT NOT NULL,
       lookup TEXT NOT NULL UNIQUE, ref TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS qc_orders (source INTEGER PRIMARY KEY, phone TEXT NOT NULL, ts BIGINT NOT NULL,
       status TEXT NOT NULL, payload TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS qc_settings (
       singleton INTEGER PRIMARY KEY, prompt TEXT NOT NULL, budget INTEGER NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS qc_contacts (
       phone TEXT PRIMARY KEY, name TEXT NOT NULL, since BIGINT NOT NULL,
       mode TEXT NOT NULL DEFAULT 'manual', mode_at BIGINT NOT NULL DEFAULT 0,
       note TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'open',
       unread INTEGER NOT NULL DEFAULT 0, issue TEXT NOT NULL DEFAULT '',
       cursor_ts BIGINT NOT NULL DEFAULT 0)""",
    """CREATE TABLE IF NOT EXISTS qc_messages (
       seq SERIAL PRIMARY KEY, phone TEXT NOT NULL, remote_id TEXT NOT NULL,
       outgoing INTEGER NOT NULL, body TEXT NOT NULL, ts BIGINT NOT NULL,
       author TEXT NOT NULL, UNIQUE (phone, remote_id))""",
    "CREATE INDEX IF NOT EXISTS qc_thread ON qc_messages(phone, ts, seq)",
    """CREATE TABLE IF NOT EXISTS qc_quotes (
       source INTEGER PRIMARY KEY, phone TEXT NOT NULL, ts BIGINT NOT NULL,
       draft TEXT NOT NULL, options TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS qc_checkout (
       phone TEXT PRIMARY KEY, ts BIGINT NOT NULL, data TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS qc_usage (
       source INTEGER PRIMARY KEY, month TEXT NOT NULL, phone TEXT NOT NULL,
       ts BIGINT NOT NULL, state TEXT NOT NULL, model TEXT NOT NULL DEFAULT '',
       cost INTEGER NOT NULL, input_tokens INTEGER DEFAULT 0, output_tokens INTEGER DEFAULT 0,
       draft TEXT NOT NULL DEFAULT '')""",
    """CREATE TABLE IF NOT EXISTS qc_sends (
       request_id TEXT PRIMARY KEY, phone TEXT NOT NULL, stage TEXT NOT NULL)""",
)


class Database:
    def __init__(self, path):
        self.pg = path.startswith(('postgresql://', 'postgres://'))
        self.lock = RLock()
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            self.raw = psycopg.connect(path, row_factory=dict_row, autocommit=True, connect_timeout=8)
        else:
            Path(path).parent.mkdir(exist_ok=True, parents=True)
            self.raw = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=10)
            self.raw.row_factory = sqlite3.Row
            self.raw.execute("PRAGMA journal_mode=WAL")
        with self.tx():
            for sql in SCHEMA:
                self.run(sql if self.pg else sql.replace("SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT"))

    @contextmanager
    def tx(self, write=True):
        with self.lock:
            self.raw.execute("BEGIN" if self.pg or not write else "BEGIN IMMEDIATE")
            try:
                if self.pg and write:
                    self.raw.execute("SELECT pg_advisory_xact_lock(74942137)")
                yield self
                self.raw.execute("COMMIT")
            except BaseException:
                self.raw.execute("ROLLBACK")
                raise

    def run(self, sql, *args):
        return self.raw.execute(sql.replace('?', '%s') if self.pg else sql, args)

    def all(self, sql, *args):
        return [dict(row) for row in self.run(sql, *args).fetchall()]

    def one(self, sql, *args):
        row = self.run(sql, *args).fetchone()
        return dict(row) if row is not None else None

    def close(self):
        self.raw.close()
