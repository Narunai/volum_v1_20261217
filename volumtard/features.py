"""Ten-minute bars and indicators derived from finalized seconds."""
from math import log
from statistics import median


def bar(rows, end):
    if len(rows) != 600 or any(
        row["t"] != end-600+i or not row["valid"] for i,row in enumerate(rows)
    ):
        return None
    return dict(end=end, close=rows[-1]["close"],
                high=max(r["high"] for r in rows),low=min(r["low"] for r in rows),
                **{k:sum(r[k] for r in rows) for k in ("base","quote","buy")})


def indicators(bars):
    if len(bars) != 37 or any(b is None for b in bars):
        return None
    current = bars[-1]
    v,a,b = (current[k] for k in ("quote","base","buy"))
    normal = median(d["quote"] for d in bars[:-1])
    prev = bars[-2]["close"]
    if min(v,a,normal,prev) <= 0 or not 0 <= b <= v:
        return None
    relative = log(v/normal)
    imbalance = 2*b/v-1
    close = current["close"]
    return [relative,imbalance,close*a/v-1,close/prev-1,imbalance*relative]


def atr14(bars):
    pairs = zip(bars[-15:-1],bars[-14:])
    return sum(max(b["high"]-b["low"],abs(b["high"]-a["close"]),abs(b["low"]-a["close"]))
               for a,b in pairs)/14


def features(rows, end):
    if end % 600 or len(rows) != 22200:
        return None
    bars = [bar(rows[i:i+600],end-21600+i) for i in range(0,22200,600)]
    return indicators(bars)
