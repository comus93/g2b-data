"""Cooperative admission deadline and exact main-SQLite-file page limits."""
import sqlite3
from time import monotonic_ns
from .wire import SourceError

class Pause(SourceError):
    """A valid, explicitly incomplete checkpoint; never operational success."""

class RunGuard:
    def __init__(self,max_seconds=None,max_growth_bytes=None,max_db_bytes=None):
        if max_seconds is not None and not 1<=max_seconds<=3000:
            raise ValueError("invalid_max_seconds")
        if any(n is not None and not 1<=n<=64*1024**3 for n in (max_growth_bytes,max_db_bytes)):
            raise ValueError("invalid_database_byte_budget")
        self.max_growth=max_growth_bytes
        self.max_db=max_db_bytes
        self.deadline_ns=None if max_seconds is None else monotonic_ns()+max_seconds*1_000_000_000
        self.page_cap=None
        self.space_reason=None

    def bind(self,c):
        size=c.execute("PRAGMA page_size").fetchone()[0]
        count=c.execute("PRAGMA page_count").fetchone()[0]
        caps=[]
        if self.max_db is not None:
            caps.append((self.max_db//size,"max_reached"))
        if self.max_growth is not None:
            caps.append((count+self.max_growth//size,"run_growth_limit"))
        if caps:
            cap,reason=min(caps)
            if cap<1:
                raise ValueError("byte_budget_below_one_sqlite_page")
            if cap<count:
                # Opening an already oversized file never licenses a replacement.
                raise SourceError("existing_database_over_absolute_limit")
            self.page_cap=c.execute("PRAGMA max_page_count="+str(cap)).fetchone()[0]
            self.space_reason=reason
            if self.page_cap>cap:
                raise SourceError("database_limit_not_applied")

    def admit(self,c):
        if self.deadline_ns is not None and monotonic_ns()>=self.deadline_ns:
            raise Pause("run_time_limit")
        if self.page_cap is not None and c.execute("PRAGMA page_count").fetchone()[0]>=self.page_cap:
            raise Pause(self.space_reason)

    def database_pause(self,exc):
        # SQLite does not distinguish a page-count cap from an actually full
        # disk. Both must stop before the next request; neither certifies a page.
        if self.space_reason and getattr(exc,"sqlite_errorcode",None)==sqlite3.SQLITE_FULL:
            return self.space_reason
        return None
