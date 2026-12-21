"""Profile a local SQLite table or the labelled G2B pilot business slices."""
import argparse
import ctypes
import hashlib
import importlib.metadata
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path

os.environ.setdefault("MPLBACKEND", "Agg")
import pandas as pd
from data_profiling import ProfileReport


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def peak_mb():
    if os.name != "nt":
        return None
    from ctypes import wintypes

    class Counters(ctypes.Structure):
        _fields_ = [
            ("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
            *((name, ctypes.c_size_t) for name in (
                "PeakWorkingSetSize WorkingSetSize QuotaPeakPagedPoolUsage QuotaPagedPoolUsage "
                "QuotaPeakNonPagedPoolUsage QuotaNonPagedPoolUsage PagefileUsage PeakPagefileUsage"
            ).split()),
        ]

    current_process = ctypes.windll.kernel32.GetCurrentProcess
    current_process.restype = wintypes.HANDLE
    get_info = ctypes.windll.psapi.GetProcessMemoryInfo
    get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
    counter = Counters()
    counter.cb = ctypes.sizeof(counter)
    if get_info(current_process(), ctypes.byref(counter), counter.cb):
        return round(counter.PeakWorkingSetSize / 2**20, 1)
    return None


def pilot_select(kind, status):
    return """SELECT s.*, w.day AS pilot_query_day, w.stream AS pilot_api_route,
                     w.status AS pilot_window_status
              FROM standards AS s
              JOIN local_source_observations AS o ON o.src=s.src
              JOIN local_windows AS w ON w.id=o.window_id
              WHERE s.stream_kind=? AND w.status=?""", (kind, status)


def run_profile(c, name, query, params, out_dir, row_cap, mode, db, include_amount=False):
    began, cpu = time.perf_counter(), time.process_time()
    total = c.execute(f"SELECT COUNT(*) FROM ({query})", params).fetchone()[0]
    report = {"slice": name, "database": str(db), "population_rows": total, "row_cap": row_cap,
              "mode": mode, "selection_sql": query, "selection_parameters": list(params),
              "fg_data_profiling": importlib.metadata.version("fg-data-profiling")}
    out = out_dir / name
    if total == 0:
        report.update(profiled_rows=0, status="empty; no HTML/JSON profile")
        out.with_suffix(".scope.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print(json.dumps(report, ensure_ascii=True), flush=True)
        return
    if row_cap and total > row_cap:
        # Stable hash order; do not take the earliest rows of a date/category-ordered table.
        # Hash selected values rather than rowid, enabling views and WITHOUT ROWID tables.
        fields = [col[0] for col in c.execute(f"SELECT * FROM ({query}) LIMIT 0", params).description]
        parts = ", ".join(quote(col) for col in fields)
        frame = pd.read_sql_query(
            f"SELECT * FROM ({query}) ORDER BY sample_key({parts}) LIMIT ?", c, params=(*params, row_cap)
        )
        scope = "sample: stable SHA-256 ordering of selected row values"
    else:
        frame = pd.read_sql_query(query, c, params=params)
        scope = "all selected rows"
    blank_counts = {}
    for col in frame.select_dtypes(include="object"):
        blank = frame[col].map(lambda val: isinstance(val, str) and not val.strip())
        blank_counts[col] = int(blank.sum())
        if blank_counts[col]:
            frame.loc[blank, col] = None
    report.update(source_blank_rows_per_column=blank_counts,
                  missing_value_policy="empty or whitespace-only text treated as missing in the profile, not in SQLite")
    if include_amount:
        # Keep reported values. Numeric interpretation is diagnostic; not a KRW conversion.
        frame["amount_numeric"] = pd.to_numeric(frame["amount"].str.strip().str.replace(",", "", regex=False),
                                                errors="coerce")
    for col in frame.select_dtypes(include="object"):
        if frame[col].map(lambda val: isinstance(val, bytes)).any():
            frame[col] = frame[col].map(lambda val: val.hex() if isinstance(val, bytes) else val)
    report.update(profiled_rows=len(frame), sampling=scope, columns=list(frame.columns),
                  duplicate_rows_after_first=int(frame.duplicated().sum()),
                  dataframe_bytes=int(frame.memory_usage(index=True, deep=True).sum()))
    profile = ProfileReport(frame, title=f"{name} ({len(frame):,}/{total:,} rows; {scope})",
                            minimal=mode=="minimal", progress_bar=False, pool_size=2)
    html = out.with_suffix(".html")
    data = out.with_suffix(".json")
    profile.to_file(html)
    profile.to_file(data)
    with data.open(encoding="utf-8") as f:
        rendered = json.load(f)
    if rendered["table"]["n"] != len(frame) or not html.stat().st_size:
        raise RuntimeError("Rendered profile did not reconcile to selected data")
    report.update(status="verified", wall_seconds=round(time.perf_counter()-began, 2),
                  process_cpu_seconds=round(time.process_time()-cpu, 2),
                  process_peak_working_set_mib=peak_mb(),
                  html_bytes=html.stat().st_size, json_bytes=data.stat().st_size)
    out.with_suffix(".scope.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=True), flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True, type=Path, help="Existing local SQLite file (read-only)")
    ap.add_argument("--output", required=True, type=Path, help="New output directory; may be any project")
    sel = ap.add_mutually_exclusive_group(required=True)
    sel.add_argument("--table", help="Existing table/view name (case sensitive)")
    sel.add_argument("--pilot", action="store_true", help="Run labelled slices for the Open Standard pilot")
    ap.add_argument("--max-rows", type=int, default=20000, help="Cap per slice. 0 means all rows (memory warning)")
    ap.add_argument("--mode", choices=["minimal","full"], default="minimal")
    a = ap.parse_args()
    if a.max_rows < 0:
        ap.error("--max-rows must be non-negative")
    db = a.db.resolve(strict=True)
    a.output.resolve().mkdir(parents=True, exist_ok=False)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as c:
        c.execute("PRAGMA query_only=ON")
        c.execute("PRAGMA trusted_schema=OFF")
        c.create_function("sample_key", -1, lambda *row:
                          hashlib.sha256(repr(row).encode("utf-8")).hexdigest(), deterministic=True)
        c.execute("BEGIN")
        if a.pilot:
            specs = []
            for kind, status, name in [
                ("std_bid", "done", "standards-bids-complete"),
                ("std_contract", "done", "standards-contracts-complete"),
                ("std_award", "done", "standards-awards-complete"),
                ("std_award", "invalid", "standards-awards-partial"),
            ]:
                q, params = pilot_select(kind, status)
                specs.append((name, q, params, kind != "std_bid"))
            specs += [("contract-parties-standard-representatives", "SELECT * FROM contract_parties", (), False)]
        else:
            if not c.execute("SELECT 1 FROM sqlite_schema WHERE name=? AND type IN ('table','view')",
                             (a.table,)).fetchone():
                ap.error("No table or view with the exact supplied name")
            stem = re.sub(r"[^A-Za-z0-9_-]", "_", a.table)
            specs = [(f"table-{stem}", "SELECT * FROM " + quote(a.table), (), False)]
        for name, q, params, money in specs:
            run_profile(c, name, q, params, a.output, a.max_rows, a.mode, db, money)


if __name__ == "__main__":
    main()
