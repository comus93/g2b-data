"""Pinned collector registry is authoritative for the wire operation and parameters."""
from dataclasses import dataclass
from datetime import date, timedelta

BUSINESS = {"goods": ("Thng", "1"), "foreign": ("Frgcpt", "2"),
            "construction": ("Cnstwk", "3"), "services": ("Servc", "5")}

@dataclass(frozen=True)
class Stream:
    service: str
    kind: str
    business: str
    op: str

    @property
    def id(self):
        return self.op + ":" + self.business

def streams():
    for b, (suffix, _) in BUSINESS.items():
        for svc, kind, op in (
            ("bids", "bid", "getBidPblancListInfo" + suffix + "02"),
            ("awards", "award", "getScsbidListSttus" + suffix),
            ("contracts", "contract", "getCntrctInfoList" + suffix),
            ("contracts", "change", "getCntrctInfoList" + suffix + "ChgHstry"),
            ("contracts", "delete", "getCntrctInfoList" + suffix + "DltHstry"),
        ):
            yield Stream(svc, kind, b, op)
    yield Stream("standard", "std_bid", "all", "getDataSetOpnStdBidPblancInfo")
    yield Stream("standard", "std_contract", "all", "getDataSetOpnStdCntrctInfo")
    for b in BUSINESS:
        yield Stream("standard", "std_award", b, "getDataSetOpnStdScsbidInfo")

STREAMS = {i.id: i for i in streams()}

def process_stream(business):
    return Stream("process", "process", business, "getCntrctProcssIntgOpen" + BUSINESS[business][0])

def dates(start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last or (last - first).days > 366:
        raise ValueError("invalid_date_interval")
    for offset in range((last - first).days + 1):
        yield (first + timedelta(days=offset)).isoformat()
