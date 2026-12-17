"""Reproduce the Jan-Jun 2026 Binance.com BTCUSDT screen. Public data only.

Run with python docs/research/btc_volume_check.py. No account or third-party libraries.
Column mapping and time units: https://github.com/binance/binance-public-data
"""
import csv, hashlib, io, statistics, urllib.request, zipfile
from datetime import datetime, timezone

def get(url):
    with urllib.request.urlopen(url, timeout=30) as f:
        return f.read()

def minutes():
    expected = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())
    for month in range(1, 7):
        name = f"BTCUSDT-1m-2026-{month:02d}"
        url = "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1m/" + name + ".zip"
        checksum = get(url + ".CHECKSUM").decode().split()[0]
        data = get(url)
        if hashlib.sha256(data).hexdigest() != checksum:
            raise ValueError(name + " checksum mismatch")
        with zipfile.ZipFile(io.BytesIO(data)) as z, z.open(name + ".csv") as f:
            for row in csv.reader(io.TextIOWrapper(f, encoding="ascii")):
                if int(row[0]) != expected * 1_000_000:
                    raise ValueError(f"Gap at {expected}")
                yield (expected, *[float(row[i]) for i in (1,3,4,5,7,10)])
                expected += 60
    assert expected == int(datetime(2026, 7, 1, tzinfo=timezone.utc).timestamp())

rows = list(minutes())
print(len(rows), rows[0], rows[-1])

# A bar with key i ends immediately before minute i.
bars, history = {}, []
for i in range(10, len(rows), 10):
    chunk = rows[i-10:i]
    base, quote, buys = (sum(row[j] for row in chunk) for j in (4,5,6))
    if len(history) >= 36 and min(base, quote, statistics.median(history[-36:])) > 0:
        rv = quote / statistics.median(history[-36:])
        imbalance = 2*buys/quote - 1
        close, vwap = chunk[-1][3], quote/base
        enter = rv >= 1.5 and imbalance >= .2 and close > vwap and close > rows[i-11][3]
        leave = imbalance <= 0 or close <= vwap
        bars[i] = (enter, leave)
    history.append(quote)
print("Signals", sum(a for a,b in bars.values()))

def simulate(cost, use_halt=True):
    # Approximate a full round trip by a fixed fraction of entry notional.
    equity = high = start_day = 500.
    max_dd = 0.
    day = entry = pending = None
    pnl, reasons = [], []
    halted = False
    last = None
    for i,(t,op,low,close,*_) in enumerate(rows):
        if day != (t+7*3600)//86400:
            day = (t+7*3600)//86400
            start_day = mark if i else equity
            count = 0
            locked = False
        # Use the previous 10 closed minutes and execute at the next minute open.
        action, pending = pending, None
        if i in bars and not action:
            enter, leave = bars[i]
            if entry:
                if leave or i-signal_at >= 60:
                    pending = "model" if leave else "time"
            elif enter and not (locked or halted) and count < 3:
                pending = "buy"
        elif action == "buy":
            size = min(50., equity, 1./(.01+cost))
            entry = op
            count += 1
            signal_at = i-1
        reason = action if action in ("model","time","risk") else None
        price = op
        if entry and not reason and low <= .99*entry:
            reason = "stop"
            price = min(op,.99*entry)
        if entry and not reason and i == len(rows)-1:
            reason, price = "end", close
        if entry and reason:
            pnl.append(size*(price/entry-1-cost))
            reasons.append(reason)
            last = datetime.fromtimestamp(t, timezone.utc)
            equity += pnl[-1]
            entry = pending = None
        mark = equity + (size*(close/entry-1-cost) if entry else 0.)
        high = max(high,mark)
        max_dd = max(max_dd, high-mark)
        locked |= start_day-mark >= 3
        halted |= use_halt and high-mark >= 25
        if (locked or halted) and pending == "buy":
            pending = None
        if entry and (locked or halted):
            pending = "risk"
    print(f"cost={cost:.2%} trades={len(pnl)} wins={sum(p>0 for p in pnl)} "
          f"net={sum(pnl):+.4f} final={equity:.4f} max_dd={max_dd:.4f} "
          f"stops={reasons.count('stop')} halted={halted} last={last}")

for c in (0., .0025, .005):
    simulate(c)
simulate(.0025, False)
