"""Tests read-only boundaries and data filter results; uses a disposable alternate DB."""
import hashlib
import json
import sqlite3
import tempfile
from pathlib import Path
from time import perf_counter

from db_access import DEFAULT_DB, contract_slice, coverage, open_db, preview, select_query, tables


def fingerprint(path):
    with path.open("rb") as handle:
        return {"size": path.stat().st_size, "sha256": hashlib.file_digest(handle, "sha256").hexdigest()}


def verify():
    started = perf_counter()
    before = fingerprint(DEFAULT_DB)
    names = tables(DEFAULT_DB)
    windows = coverage(DEFAULT_DB)
    assert len(windows) == 12 and (windows.status == "done").sum() == 9
    all_contracts = contract_slice(DEFAULT_DB)
    weekday = contract_slice(DEFAULT_DB, day="2026-12-10")
    sunday = contract_slice(DEFAULT_DB, day="2026-12-13")
    assert (len(all_contracts), len(weekday), len(sunday)) == (10001, 9924, 77)
    category = weekday.business.dropna().iloc[0]
    filtered = contract_slice(DEFAULT_DB, day="2026-12-10", business=category)
    assert 0 < len(filtered) <= len(weekday) and filtered.business.eq(category).all()
    for forbidden in ["ATTACH DATABASE ':memory:' AS other", "PRAGMA user_version = 1"]:
        try:
            select_query(DEFAULT_DB, forbidden)
        except sqlite3.DatabaseError:
            pass
        else:
            raise AssertionError("Unexpectedly accepted non-SELECT SQL")
    with tempfile.TemporaryDirectory() as temp:
        alternate = Path(temp) / "alternate.sqlite"
        with sqlite3.connect(alternate) as db:
            db.execute('CREATE TABLE "demo table" (label TEXT)')
            db.execute('INSERT INTO "demo table" VALUES (?)', ("second database",))
        db.close()
        assert tables(alternate) == ["demo table"]
        assert preview(alternate, "demo table")[1].iloc[0]["label"] == "second database"
        assert select_query(alternate, 'SELECT COUNT(*) AS n FROM "demo table"')[0].iloc[0]["n"] == 1
        # Prove SQLite itself is read-only as well as the SQL browser.
        with open_db(alternate) as db:
            try:
                db.execute('DELETE FROM "demo table"')
            except sqlite3.OperationalError as exc:
                assert "readonly" in str(exc)
            else:
                raise AssertionError("Write succeeded in read-only mode")
    assert before == fingerprint(DEFAULT_DB)
    print(json.dumps({"tables_views": len(names), "windows_done": 9,
        "contract_dates": {"2026-12-10":len(weekday),"2026-12-13":len(sunday)},
        "tested_business": str(category),"business_filter_rows": len(filtered),
        "source_unchanged": before, "alternate_db": "passed", "seconds":round(perf_counter()-started,3)}))


if __name__ == "__main__":
    verify()
