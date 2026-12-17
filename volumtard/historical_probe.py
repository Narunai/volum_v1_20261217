"""Exercise the paper order ladder on recorded trades and quotes from Tardis."""
import argparse
from collections import Counter, deque
from contextlib import closing
import csv
from datetime import date
import gzip
import json
from pathlib import Path
import sqlite3

from . import feed
from .features import atr14, bar, indicators
from .historical import save_manifest, stamp
from .paper import Paper
from .model import TRAIN_SECONDS, allow_plan, fit
from .planner import Rules, cost, plan
from .run import market_quote, play_second

VENUE = "binance-global-tardis"


def load_day(db, root, day):
    start = stamp(day)
    end = start+86_400_000
    counts = Counter()
    feed.init(db)

    def trade_rows():
        with gzip.open(root/"trades.csv.gz","rt",newline="") as stream:
            for row in csv.DictReader(stream):
                if row["exchange"]!="binance" or row["symbol"]!="BTCUSDT":
                    raise ValueError("expected Binance Global Spot BTCUSDT trades")
                ts = int(row["timestamp"])//1000
                received = int(row["local_timestamp"])//1000
                if not start<=received<end:
                    continue
                if row["side"] not in ("buy","sell"):
                    counts["unknown_side"] += 1
                    continue
                late = received >= (ts//1000+3)*1000
                counts["late"] += late
                counts["trades"] += 1
                yield (VENUE,int(row["id"]),ts,received,row["price"],row["amount"],
                       row["side"]=="sell",late)

    def quote_rows():
        with gzip.open(root/"quotes.csv.gz","rt",newline="") as stream:
            for i,row in enumerate(csv.DictReader(stream)):
                if row["exchange"]!="binance" or row["symbol"]!="BTCUSDT":
                    raise ValueError("expected Binance Global Spot BTCUSDT quotes")
                received = int(row["local_timestamp"])//1000
                fields = ("bid_price","ask_price","bid_amount","ask_amount")
                if start<=received<end and all(row[k] for k in fields):
                    counts["quotes"] += 1
                    yield (VENUE,i,received,*(row[k] for k in fields))

    db.executemany("INSERT OR IGNORE INTO trades VALUES(?,?,?,?,?,?,?,?)",trade_rows())
    db.executemany("INSERT INTO quotes VALUES(?,?,?,?,?,?,?)",quote_rows())
    if not counts["quotes"] or not counts["trades"]:
        raise ValueError("Both trades and quotes are required")
    counts["unique_trades"] = db.execute("SELECT count(*) FROM trades").fetchone()[0]
    db.commit()
    return counts


def proxy_model(path, cutoff):
    with gzip.open(path,"rt") as stream:
        samples = [json.loads(line) for line in stream]
    left = cutoff-TRAIN_SECONDS
    if not samples or samples[0][0]>left:
        raise ValueError("The proxy must cover the full 90-day training window")
    known = [s for s in samples if left<=s[0]<s[1]<cutoff]
    return fit(known,cutoff),len(known)


def delayed_receipt_seconds(db):
    """Mark the second when a late trade becomes known to the simulator."""
    return {row[0] for row in db.execute("SELECT DISTINCT received/1000 FROM trades WHERE late=1")}


def probe(days, root, screened=False, ridge_proxy=False):
    """Test fills without claiming that a model trained on sparse days is valid."""
    results = []
    for day in days:
        with closing(sqlite3.connect(":memory:")) as tape, closing(sqlite3.connect(":memory:")) as state:
            counts = load_day(tape,root/"tardis-binance-global"/str(day),day)
            invalid = delayed_receipt_seconds(tape)
            paper = Paper(state,VENUE,Rules())
            rows, bars = deque(maxlen=602), deque(maxlen=37)
            counters = Counter()
            first = stamp(day)//1000
            model,n_train = (proxy_model(root/"binance-global-proxy-samples.jsonl.gz",first)
                             if ridge_proxy else (None,0))
            if ridge_proxy and model is None:
                raise ValueError("No historical proxy samples before the UTC training cutoff")
            max_forecast = None
            for t in range(first,first+86400):
                row = feed.finalize(tape,VENUE,t,connected=t not in invalid)
                counters["valid_seconds"] += row["valid"]
                rows.append(row)
                trades = feed.received_trades(tape,VENUE,t) if paper.s["orders"] else ()
                play_second(tape,VENUE,paper,row,trades)
                boundary = t-1
                if boundary<=first or boundary%600:
                    continue
                bars.append(bar([r for r in rows if r["t"]<boundary],boundary))
                signals = indicators(list(bars))
                if signals is None or not row["valid"]:
                    continue
                counters["usable_rounds"] += 1
                eligible = (signals[0]>=.4054651081081644 and signals[1]>=.2
                            and signals[2]>0 and signals[3]>0)
                if screened and not eligible:
                    continue
                active_ms = (boundary+4)*1000
                quote = market_quote(tape,VENUE,(boundary+2)*1000)
                execution = market_quote(tape,VENUE,active_ms+1)
                if not quote or not execution:
                    continue
                bid,ask = quote
                rate = cost(bid,ask)
                if model:
                    forecast = float(model.predict([signals])[0])
                    max_forecast = forecast if max_forecast is None else max(max_forecast,forecast)
                    counters["forecasts"] += 1
                    if not allow_plan(forecast,float(rate)):
                        continue
                    counters["forecasts_above_cost"] += 1
                new = plan(paper.account(),dict(P=(bid+ask)/2,ask=execution[1],
                           ATR14=atr14(list(bars)),c=rate,boundary=boundary),paper.rules)
                if new:
                    paper.stage(new,active_ms,rate)
                    paper.save()
            journal = [dict(event=event,receipt_ms=ms,detail=json.loads(detail))
                       for event,ms,detail in state.execute(
                           "SELECT kind,ms,detail FROM paper_log ORDER BY id")]
            item = dict(date=str(day),feed=dict(counts),observations=dict(counters),
                        training_rows=n_train,peak_forecast=max_forecast,paper=paper.state(),
                        journal=journal)
            results.append(item)
            print(json.dumps({k:v for k,v in item.items() if k!="journal"},default=str),flush=True)
    selection = "ridge_trade_price_proxy" if ridge_proxy else (
        "original_volume_screen" if screened else "all_eligible_rounds")
    return dict(status="historical_order_execution_probe",venue=VENUE,selection=selection,
                resetting_to_500_each_day=True,
                training_target="1s last trade" if ridge_proxy else None,
                results=results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("days",nargs="+",type=date.fromisoformat)
    method = parser.add_mutually_exclusive_group()
    method.add_argument("--screened",action="store_true")
    method.add_argument("--ridge-proxy",action="store_true")
    parser.add_argument("--root",type=Path,default=Path("data/history"))
    args = parser.parse_args()
    suffix = "ridge-proxy" if args.ridge_proxy else ("screened" if args.screened else "mechanical")
    for day in args.days:
        report = probe([day],args.root,args.screened,args.ridge_proxy)
        encoded = json.loads(json.dumps(report,default=str))
        name = f"probe-{day}-{suffix}.json"
        save_manifest(args.root/name,encoded)


if __name__ == "__main__":
    main()
