"""Public streams and an append-only record of finalized seconds."""
import asyncio
import json
import logging
import sqlite3
import time
from urllib.request import urlopen

STREAM = {
    "th": "wss://nbstream.binance.th/w3w/wsa/stream",
    "global": "wss://data-stream.binance.vision/stream",
}
EXCHANGE = {
    "th": "https://api.binance.th/api/v1/exchangeInfo?symbol=BTCUSDT",
    "global": "https://data-api.binance.vision/api/v3/exchangeInfo?symbol=BTCUSDT",
}
LOG = logging.getLogger(__name__)


def init(db):
    db.row_factory = sqlite3.Row
    db.executescript("""
    CREATE TABLE IF NOT EXISTS trades(
        venue TEXT, id INTEGER, t INTEGER, received INTEGER, p TEXT, q TEXT,
        maker INTEGER, late INTEGER, PRIMARY KEY(venue,id)
    );
    CREATE INDEX IF NOT EXISTS trade_time ON trades(venue,t,id);
    CREATE INDEX IF NOT EXISTS trade_receive ON trades(venue,received,id);
    CREATE TABLE IF NOT EXISTS quotes(
        venue TEXT, id INTEGER, received INTEGER, bid TEXT, ask TEXT, bid_qty TEXT,
        ask_qty TEXT, PRIMARY KEY(venue,id)
    );
    CREATE INDEX IF NOT EXISTS quote_receive ON quotes(venue,received);
    CREATE TABLE IF NOT EXISTS seconds(
        venue TEXT, t INTEGER, valid INTEGER, open REAL, high REAL, low REAL,
        close REAL, base REAL, quote REAL, buy REAL, bid TEXT, ask TEXT,
        bid_qty TEXT, ask_qty TEXT, quote_ms INTEGER, PRIMARY KEY(venue,t)
    );
    CREATE TABLE IF NOT EXISTS metadata(venue TEXT PRIMARY KEY, value TEXT);
    """)


def ingest(db, venue, event, received_ms):
    """Insert a trade or quote after init; commit at the caller's boundary."""
    if db.row_factory is None:
        init(db)
    if event.get("s") != "BTCUSDT":
        return "ignored"
    if event.get("e") == "trade":
        second = event["T"] // 1000
        late = db.execute("SELECT 1 FROM seconds WHERE venue=? AND t=?",
                          (venue, second)).fetchone() is not None
        cur = db.execute("INSERT OR IGNORE INTO trades VALUES(?,?,?,?,?,?,?,?)",
                         (venue,event["t"],event["T"],received_ms,event["p"],
                          event["q"],event["m"],late))
        if not cur.rowcount:
            return "duplicate"
        return "late" if late else "ok"
    if {"u","b","a","B","A"} <= event.keys():
        cur = db.execute("INSERT OR IGNORE INTO quotes VALUES(?,?,?,?,?,?,?)",
                         (venue,event["u"],received_ms,event["b"],event["a"],event["B"],event["A"]))
        return "ok" if cur.rowcount else "duplicate"
    return "ignored"


def seconds(db, venue, start, end):
    return [dict(row) for row in db.execute(
        "SELECT * FROM seconds WHERE venue=? AND t>=? AND t<? ORDER BY t",
        (venue,start,end))]


def received_trades(db, venue, second):
    for row in db.execute("""
        SELECT * FROM trades WHERE venue=? AND received>=? AND received<? AND late=0
        ORDER BY received, id
        """, (venue, 1000*second,1000*(second+1))):
        yield dict(t=row["id"],T=row["t"],p=row["p"],q=row["q"],m=bool(row["maker"])), row["received"]


def finalize(db, venue, second, connected=True):
    start, end = second*1000, (second+1)*1000
    ticks = db.execute("""
        SELECT p,q,maker FROM trades WHERE venue=? AND t>=? AND t<? AND late=0 ORDER BY t,id
        """, (venue,start,end)).fetchall()
    quote = db.execute("""
        SELECT * FROM quotes WHERE venue=? AND received<? AND received>=?
        ORDER BY received DESC,id DESC LIMIT 1
        """, (venue,end,end-3000)).fetchone()
    prev = db.execute("SELECT close FROM seconds WHERE venue=? AND t=?", (venue,second-1)).fetchone()
    prices = [float(t["p"]) for t in ticks]
    base = sum(float(t["q"]) for t in ticks)
    value = sum(float(t["p"])*float(t["q"]) for t in ticks)
    buys = sum(float(t["p"])*float(t["q"]) for t in ticks if not t["maker"])
    last = prev["close"] if prev else None
    bid, ask, bid_qty, ask_qty, ts = (
        (quote[k] for k in ("bid","ask","bid_qty","ask_qty","received")) if quote else (None,)*5)
    valid = bool(connected and bid is not None and 0 < float(bid) <= float(ask) and (prices or last))
    db.execute("INSERT OR IGNORE INTO seconds VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
               (venue,second,valid,prices[0] if prices else last,max(prices) if prices else last,
                min(prices) if prices else last,prices[-1] if prices else last,
                base,value,buys,bid,ask,bid_qty,ask_qty,ts))
    return dict(db.execute("SELECT * FROM seconds WHERE venue=? AND t=?", (venue,second)).fetchone())


def fetch_symbol(venue):
    with urlopen(EXCHANGE[venue], timeout=10) as response:
        data = json.load(response)
    symbol = next(s for s in data["symbols"] if s["symbol"] == "BTCUSDT")
    if symbol["status"] != "TRADING":
        raise ValueError(f"{venue} BTCUSDT status={symbol['status']}")
    return symbol


def _th_get(path):
    with urlopen("https://api.binance.th/api/v1/"+path,timeout=5) as response:
        return json.load(response)


async def collect(venue, path, duration=None, observer=None):
    """Write one row per UTC second. Pass finalized rows to the optional observer."""
    from websockets.asyncio.client import connect
    from websockets.exceptions import WebSocketException

    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        init(db)
        try:
            symbol = await asyncio.to_thread(fetch_symbol, venue)
        except (OSError, TimeoutError):
            if observer or not db.execute("SELECT 1 FROM metadata WHERE venue=?", (venue,)).fetchone():
                raise
        else:
            db.execute("REPLACE INTO metadata VALUES(?,?)", (venue,json.dumps(symbol)))
        db.commit()
        next_second = int(time.time()) + 1
        invalid = set()
        ready = False
        last_id = None

        async def poll_th():
            nonlocal ready,last_id
            delay = 1
            while True:
                started = time.monotonic()
                try:
                    query = ("&limit=10" if last_id is None else
                             f"&limit=1000&fromId={last_id+1}")
                    ticks, book = await asyncio.gather(
                        asyncio.to_thread(_th_get,"aggTrades?symbol=BTCUSDT"+query),
                        asyncio.to_thread(_th_get,"ticker/bookTicker?symbol=BTCUSDT"),
                    )
                    ms = time.time_ns()//1_000_000
                    quote = dict(s="BTCUSDT",u=ms,b=book["bidPrice"],a=book["askPrice"],
                                 B=book["bidQty"],A=book["askQty"])
                    ingest(db,venue,quote,ms)
                    for trade in ticks:
                        current = int(trade["a"])
                        if last_id is not None and current <= last_id:
                            continue
                        if last_id is not None and current != last_id+1:
                            invalid.add(ms//1000)
                        last_id = current
                        if trade["T"]//1000 < first_second:
                            continue
                        event = dict(s="BTCUSDT",e="trade",t=current,T=trade["T"],
                                     p=trade["p"],q=trade["q"],m=trade["m"])
                        if ingest(db,venue,event,ms) == "late":
                            invalid.add(ms//1000)
                    if not ready:
                        LOG.info("Receiving %s BTCUSDT public REST data",venue)
                    ready = True
                    delay = 1
                except (OSError,ValueError,KeyError,TypeError) as exc:
                    ready = False
                    invalid.add(int(time.time()))
                    LOG.warning("%s REST feed interrupted: %s",venue,exc)
                    delay = min(delay*2,60)
                await asyncio.sleep(max(0,delay-(time.monotonic()-started)))

        async def receive():
            nonlocal ready,last_id
            delay = 1
            while True:
                try:
                    url = STREAM[venue]+"?streams=btcusdt@trade/btcusdt@bookTicker"
                    async with connect(url,open_timeout=10,close_timeout=2) as ws:
                        ready = True
                        LOG.info("Connected to %s BTCUSDT",venue)
                        async for packet in ws:
                            ms = time.time_ns()//1_000_000
                            event = json.loads(packet).get("data",{})
                            result = ingest(db,venue,event,ms)
                            if event.get("e") == "trade" and result in ("ok","late"):
                                trade_id = event["t"]
                                if last_id is not None and trade_id != last_id+1:
                                    invalid.add(ms//1000)
                                    invalid.add(event["T"]//1000)
                                last_id = max(last_id or 0,trade_id)
                            if result == "late":
                                invalid.add(ms//1000)
                            delay = 1
                except (OSError,TimeoutError,WebSocketException) as exc:
                    LOG.warning("%s feed interrupted: %s",venue,exc)
                finally:
                    ready = False
                    invalid.add(int(time.time()))
                await asyncio.sleep(delay)
                delay = min(delay*2,30)

        first_second = next_second
        task = asyncio.create_task(poll_th() if venue=="th" else receive())
        try:
            deadline = None if duration is None else time.monotonic()+duration
            while deadline is None or time.monotonic()<deadline:
                now = int(time.time())
                invalid = {t for t in invalid if t >= next_second}
                if not ready:
                    invalid.add(now)
                while next_second+3 <= now:
                    row = finalize(db,venue,next_second,next_second not in invalid)
                    db.commit()
                    if observer:
                        observer(db,row)
                    next_second += 1
                await asyncio.sleep(.10)
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            db.commit()
        return dict(db.execute("""
            SELECT count(*) AS seconds,coalesce(sum(valid),0) AS valid_seconds,
                   max(t) AS last_second FROM seconds WHERE venue=?
            """,(venue,)).fetchone())
