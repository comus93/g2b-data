"""SQLite exclusively in read-only mode; never modify the source database."""
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from time import monotonic

import pandas as pd

DEFAULT_DB = Path(r"D:\Workspace\db\g2b-data\state\standard-only-pilot-20261210-13\corpus\g2b.sqlite")


def quote(name):
    return '"' + name.replace('"', '""') + '"'


@contextmanager
def open_db(path):
    path = Path(path).expanduser().resolve(strict=True)
    if not path.is_file():
        raise ValueError("Database path must refer to an existing SQLite file")
    with_close = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
    try:
        with_close.execute("PRAGMA query_only=ON")
        with_close.execute("PRAGMA trusted_schema=OFF")
        yield with_close
    finally:
        with_close.close()


def tables(path):
    with open_db(path) as db:
        return [row[0] for row in db.execute(
            """SELECT name FROM sqlite_schema WHERE type IN ('table','view')
               AND name NOT LIKE 'sqlite_%' ORDER BY name"""
        )]


def preview(path, table, limit=100):
    with open_db(path) as db:
        columns = pd.read_sql_query("SELECT * FROM pragma_table_info(?)", db, params=(table,))
        rows = pd.read_sql_query(f"SELECT * FROM {quote(table)} LIMIT ?", db, params=(limit,))
    return columns, rows


def select_query(path, sql, limit=1000, seconds=10):
    def authorize(action, arg1, arg2, database, source):
        allowed = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE}
        if action == sqlite3.SQLITE_FUNCTION and (arg2 or "").lower() in {"load_extension", "writefile", "readfile"}:
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK if action in allowed else sqlite3.SQLITE_DENY

    with open_db(path) as db:
        db.set_authorizer(authorize)
        deadline = monotonic() + seconds
        db.set_progress_handler(lambda: int(monotonic() >= deadline), 1000)
        cursor = db.execute(sql)
        values = cursor.fetchmany(limit + 1)
        return pd.DataFrame.from_records(values[:limit], columns=[c[0] for c in cursor.description]), len(values) > limit


def coverage(path):
    with open_db(path) as db:
        return pd.read_sql_query(
            "SELECT day, stream, status, expected, observed FROM local_windows ORDER BY day, stream", db
        )


def contract_slice(path, day="All dates", business="All categories"):
    # Join source observations, not unique contract identities. DISTINCT would hide repeated observations.
    sql = """
        SELECT o.day, s.business, s.src, s.unified_no, s.title, s.amount, s.event_date
        FROM local_certified_observations o
        JOIN standards s ON s.src=o.src
        WHERE s.stream_kind='std_contract'
    """
    params = []
    if day != "All dates":
        sql += " AND o.day=?"
        params.append(day)
    if business != "All categories":
        sql += " AND s.business=?"
        params.append(business)
    with open_db(path) as db:
        return pd.read_sql_query(sql, db, params=params)
