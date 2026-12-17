"""CLI and the shared clock for live collection and historical replay."""
import argparse
import asyncio
from collections import deque
from contextlib import closing, contextmanager
import json
import logging
from pathlib import Path
import sqlite3
import time

from . import feed
from . import monitor
from .features import atr14, bar, indicators
from .model import TRAIN_SECONDS, allow_plan, fit
from .paper import Paper
from .planner import Rules, cost, dec, plan

DAY = 86400
TEST_WINDOW = 30*DAY


def eligible(trades, net, stress_net, positive_windows, worst_dd):
    return trades>=100 and net>0 and stress_net>0 and positive_windows>=2 and worst_dd<25


def market_quote(db, venue, ms):
    row = db.execute("""
        SELECT bid,ask FROM quotes WHERE venue=? AND received<? AND received>=?
        ORDER BY received DESC,id DESC LIMIT 1
        """,(venue,ms,ms-3000)).fetchone()
    if row is None:
        return None
    bid,ask = map(dec,row)
    return (bid,ask) if 0 < bid <= ask else None


def rules_for(db, venue):
    row = db.execute("SELECT value FROM metadata WHERE venue=?", (venue,)).fetchone()
    if row is None:
        raise ValueError("No saved exchangeInfo for BTCUSDT. Collect public data first.")
    return Rules.from_symbol(json.loads(row[0]))


class Signals:
    """Generate features and labels only as each ten-minute bar becomes known."""
    def __init__(self, start):
        self.start = start
        self.bars = deque(maxlen=37)
        self.samples = deque()
        self.previous = None
        self.model = None
        self.day = None

    def update(self, boundary, current, quote):
        if self.previous and self.previous[0] != boundary-600:
            self.bars.clear()
            self.previous = None
        self.bars.append(current)
        x = indicators(list(self.bars))
        now = boundary+2
        mid = (quote[0]+quote[1])/2 if quote else None
        day = now//DAY
        if day != self.day:
            self.day = day
            cutoff = day*DAY
            while self.samples and self.samples[0][0] < cutoff-TRAIN_SECONDS:
                self.samples.popleft()
            self.model = fit(self.samples,cutoff) if cutoff-self.start>=TRAIN_SECONDS else None
        if mid is not None and self.previous:
            prev_t,prev_x,prev_mid = self.previous
            if prev_x is not None and prev_mid is not None and current is not None:
                self.samples.append((prev_t,now,prev_x,float(mid/prev_mid-1)))
        self.previous = (boundary,x,mid)
        forecast = float(self.model.predict([x])[0]) if self.model and x is not None else None
        return forecast,x


class Baseline:
    """The original volume rules with second-level bid/ask and taker costs."""
    def __init__(self, capital):
        self.capital = dec(capital)
        self.amount = min(self.capital/10,dec(50))
        self.cash = self.capital
        self.qty = self.entry = dec(0)
        self.cash_hold = self.capital
        self.hold_qty = dec(0)
        self.start = self.count = self.day = self.closed = 0
        self.peak = self.day_equity = self.capital
        self.locked = self.halted = False
        self.intent = None
        self.equity = self.hold_equity = self.capital

    def decide(self, x, boundary):
        if x is None:
            return
        if self.qty:
            if x[1]<=0 or x[2]<=0 or boundary-self.start>=3600:
                self.intent = ("sell",boundary+2)
        elif x[0]>=0.4054651081081644 and x[1]>=.2 and x[2]>0 and x[3]>0:
            self.intent = ("buy",boundary+2)

    def tick(self, row):
        second = row["t"]
        if not row["valid"]:
            self.intent = ("sell",second) if self.qty else None
            return
        day = (second+7*3600)//DAY
        if day != self.day:
            self.count,self.day,self.day_equity,self.locked = 0,day,self.equity,False
        bid,ask = dec(row["bid"])*dec(".9999"),dec(row["ask"])*dec("1.0001")
        if not self.hold_qty:
            self.hold_qty = self.amount/ask
            self.cash_hold -= self.amount*dec("1.001")
        self.hold_equity = self.cash_hold+self.hold_qty*bid*dec(".999")
        before = self.cash+self.qty*bid*dec(".999")
        self.peak = max(self.peak,before)
        self.locked |= self.day_equity-before>=3
        self.halted |= self.peak-before>=25
        side = None
        if self.intent and second>=self.intent[1]:
            side,self.intent = self.intent[0],None
        if self.qty and (self.locked or self.halted or side=="sell" or bid<=self.entry*dec(".99")):
            self.cash += self.qty*bid*dec(".999")
            self.qty = dec(0)
            self.closed += 1
        elif not self.qty and side=="buy" and self.count<3 and not (self.locked or self.halted):
            self.entry,self.start = ask,second
            self.qty = self.amount/ask
            self.cash -= self.amount*dec("1.001")
            self.count += 1
        self.equity = self.cash+self.qty*bid*dec(".999")


def decide(paper, row, boundary, quote, forecast, bars, activation_ms=None, execution_quote=None):
    ms = (boundary+2)*1000
    if paper.s["seen_round"] >= boundary:
        return
    paper.expire(boundary)
    paper.s["seen_round"] = boundary
    orders = []
    reason = "invalid_market"
    if quote and row["valid"]:
        bid,ask = quote
        rate = cost(bid,ask,paper.fee,paper.slip)
        reason = "model_warmup" if forecast is None else "below_cost_threshold"
        if allow_plan(forecast,float(rate)):
            market = dict(P=(bid+ask)/2,ask=ask,ATR14=atr14(bars),c=rate,boundary=boundary)
            orders = plan(paper.account(),market,paper.rules)
            reason = "budget_or_position" if not orders else "eligible"
            if orders and activation_ms is not None and (
                execution_quote is None or orders[0].price >= execution_quote[1]
                or activation_ms >= orders[0].expires_at*1000
            ):
                orders,reason = [],"placement_price_or_expiry"
            if orders:
                paper.stage(orders,activation_ms if activation_ms is not None else ms,rate)
    paper._log(ms,"decision",forecast=forecast,reason=reason,orders=len(orders),
               model="ridge-v1",training_day=(boundary+2)//DAY)
    paper.save()
    logging.info("boundary=%s venue=%s decision=%s orders=%d",boundary,paper.venue,reason,len(orders))


def play_second(db, venue, paper, row, trades):
    t = row["t"]
    if t <= paper.s["last_second"]:
        return
    if paper.s["last_second"] >= 0 and t > paper.s["last_second"]+1:
        paper.tick(dict(t=t-1,valid=False))
    if row["valid"] and not paper.s["exit"]:
        for event,ms in trades:
            paper.on_trade(event,ms)
    paper.tick(row)


def history(db, venue, start, stop, signals):
    """Rebuild model history from already finalized data when starting paper mode."""
    first_boundary = (start//600+1)*600
    for boundary in range(first_boundary,stop+1,600):
        rows = feed.seconds(db,venue,boundary-600,boundary)
        quote = market_quote(db,venue,(boundary+2)*1000)
        signals.update(boundary,bar(rows,boundary),quote)


def paper_observer(venue, capital):
    paper = signals = None

    def observe(db,row):
        nonlocal paper,signals
        if paper is None:
            first = db.execute("SELECT min(t) FROM seconds WHERE venue=?",(venue,)).fetchone()[0]
            paper = Paper(db,venue,rules_for(db,venue),capital)
            signals = Signals(first)
            last_boundary = ((row["t"]-2)//600)*600
            # Model training needs only the most recent ninety days and bar warmup.
            history(db,venue,max(first,last_boundary-TRAIN_SECONDS-DAY),last_boundary,signals)
        play_second(db,venue,paper,row,feed.received_trades(db,venue,row["t"]))
        boundary = row["t"]-1
        if not boundary%600:
            quote = market_quote(db,venue,(boundary+2)*1000)
            feature_rows = feed.seconds(db,venue,boundary-600,boundary)
            forecast,_ = signals.update(boundary,bar(feature_rows,boundary),quote)
            activated = time.time_ns()//1_000_000
            latest = market_quote(db,venue,activated+1)
            decide(paper,row,boundary,quote,forecast,list(signals.bars),activated,latest)
    return observe


def replay(db, venue, capital="500"):
    feed.init(db)
    first,last = db.execute("SELECT min(t),max(t) FROM seconds WHERE venue=?", (venue,)).fetchone()
    start = (first//DAY+91)*DAY if first is not None else None
    end = start+3*TEST_WINDOW if start is not None else None
    if first is None or last+1<end:
        return dict(status="insufficient_data",first=first,last=last,required_end=end)
    rules = rules_for(db,venue)
    sig = Signals(first)
    history(db,venue,max(first,start-TRAIN_SECONDS-DAY),start-600,sig)
    base,stress = (Paper(sqlite3.connect(":memory:"),venue,rules,capital,stress=s)
                   for s in (False,True))
    comparison = Baseline(capital)
    rows = deque(feed.seconds(db,venue,start-600,start),maxlen=602)
    windows = []
    previous = dec(capital)
    invalid = 0
    forecasts = [0,0,0]
    for row in db.execute("SELECT * FROM seconds WHERE venue=? AND t>=? AND t<? ORDER BY t",
                          (venue,start,end)):
        row = dict(row)
        t = row["t"]
        while len(windows)<3 and t >= start+(len(windows)+1)*TEST_WINDOW:
            value = base.state()["equity"]
            windows.append(value-previous)
            previous = value
        invalid += not row["valid"]
        invalid += max(0,t-max(start-1,base.s["last_second"])-1)
        active = bool(base.s["orders"] or stress.s["orders"])
        trades = list(feed.received_trades(db,venue,t)) if active and row["valid"] else []
        for p in (base,stress):
            play_second(db,venue,p,row,trades)
        comparison.tick(row)
        rows.append(row)
        boundary = t-1
        if boundary>=start and not boundary%600:
            quote = market_quote(db,venue,(boundary+2)*1000)
            feature_rows = [r for r in rows if r["t"]<boundary]
            forecast,x = sig.update(boundary,bar(feature_rows,boundary),quote)
            if forecast is not None and quote and row["valid"]:
                forecasts[(boundary-start)//TEST_WINDOW] += 1
            activated = (boundary+4)*1000
            latest = market_quote(db,venue,activated+1)
            for p in (base,stress):
                decide(p,row,boundary,quote,forecast,list(sig.bars),activated,latest)
            comparison.decide(x,boundary)
    windows.append(base.state()["equity"]-previous)
    b,s = base.state(),stress.state()
    net,stress_net = b["equity"]-dec(capital),s["equity"]-dec(capital)
    positive = sum(v>0 for v in windows)
    passed = eligible(b["closed"],net,stress_net,positive,max(b["max_dd"],s["max_dd"]))
    status = ("passed" if passed else "failed") if all(forecasts) else "insufficient_data"
    return dict(status=status,start=start,end=end,forecasts_per_window=forecasts,
                base=b,stress=s,net=net,stress_net=stress_net,window_pnl=windows,
                invalid_seconds=invalid,average_closed_net=(b["closed_net"]/b["closed"] if b["closed"] else None),
                benchmarks=dict(cash_net=0,hold_net=comparison.hold_equity-dec(capital),
                                original_rules_net=comparison.equity-dec(capital)))


def demo(capital="500"):
    with closing(sqlite3.connect(":memory:")) as db:
        paper = Paper(db,"demo",capital=capital)
        bars = [dict(high=100300,low=99700,close=100000)]*37
        quote = dec(99999),dec(100001)
        decide(paper,dict(valid=True),600,quote,.0035,bars)
        for i,price in enumerate(("99699","99399","99099"),1):
            paper.on_trade(dict(t=i,T=603000+i,p=price,q=".00016",m=True),603000+i)
        paper.tick(dict(t=605,bid="103000",ask="103001",bid_qty="1",valid=True))
        return dict(status="synthetic_demo",**paper.state())


@contextmanager
def writer_lock(path):
    """Allow only one collector or paper process to advance a database."""
    with closing(sqlite3.connect(str(path)+".writer",timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise ValueError("A collector or paper process already owns this database") from exc
        yield


def run(mode, venue, path, capital="500", duration=None):
    if mode == "monitor-status":
        return monitor.read_status(path,venue)
    if mode == "monitor-stop":
        return monitor.stop(path,venue)
    if mode == "monitor":
        path.parent.mkdir(parents=True,exist_ok=True)
        with writer_lock(path):
            return asyncio.run(monitor.monitor(venue,path,capital,duration))
    if mode == "demo":
        return demo(capital)
    if mode in ("collect","paper"):
        path.parent.mkdir(parents=True,exist_ok=True)
        with writer_lock(path):
            observe = paper_observer(venue,capital) if mode=="paper" else None
            summary = asyncio.run(feed.collect(venue,path,duration,observe))
            if mode == "collect":
                return summary
            return summary | account_status(path,venue)
    if mode == "status":
        return account_status(path,venue)
    with closing(sqlite3.connect(path if path.exists() else ":memory:")) as db:
        return replay(db,venue,capital)


def account_status(path, venue):
    if not path.exists():
        return dict(status="no_database")
    with closing(sqlite3.connect(path)) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "paper_state" not in tables:
            return dict(status="collecting_only")
        row = db.execute("SELECT state FROM paper_state WHERE venue=?",(venue,)).fetchone()
        if row is None:
            return dict(status="warming_up")
        initial = json.loads(row[0])["initial"]
        paper = Paper(db,venue,rules_for(db,venue),initial)
        last = db.execute("""
            SELECT ms,kind,detail FROM paper_log WHERE venue=? ORDER BY id DESC LIMIT 10
            """,(venue,)).fetchall()
        return dict(status="paper",account=paper.state(),
                    recent=[dict(ms=ms,kind=kind,detail=json.loads(detail)) for ms,kind,detail in last])


def main():
    parser = argparse.ArgumentParser(description="Volumtard BTC/USDT paper trading")
    parser.add_argument("mode",choices=["demo","collect","paper","status","replay",
                                        "monitor","monitor-status","monitor-stop"])
    parser.add_argument("--venue",choices=sorted(feed.STREAM),default="th")
    parser.add_argument("--db",type=Path)
    parser.add_argument("--capital",type=dec,default=dec(500))
    parser.add_argument("--seconds",type=int)
    args = parser.parse_args()
    if not args.capital.is_finite() or not 0<args.capital<=1_000_000:
        parser.error("--capital must be between 0 and 1,000,000 USDT")
    if args.seconds is not None and args.seconds<=0:
        parser.error("--seconds must be positive")
    path = args.db or Path(f"data/btcusdt-{args.venue}.sqlite")
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    try:
        result = run(args.mode,args.venue,path,str(args.capital),args.seconds)
    except KeyboardInterrupt:
        return
    except (OSError,ValueError,sqlite3.Error) as exc:
        parser.exit(1,f"Error: {exc}\n")
    print(json.dumps(result,default=str,indent=2,ensure_ascii=False))


if __name__ == "__main__":
    main()
