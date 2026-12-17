"""Market observations for Codex. No order execution or paper account writes."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import logging
import math
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time
from urllib.request import urlopen

from . import feed
from .features import atr14, indicators
from .planner import Rules, cost, dec, plan, risk_budget, target

MODEL = "gpt-6.3-astra"
NEAR = Decimal("0.001")
THAI = timezone(timedelta(hours=7))
LOG = logging.getLogger(__name__)
SCHEMA = {
    "type": "object", "additionalProperties": False,
    "required": ["action", "levels", "rationale_th"],
    "properties": {
        "action": {"type": "string", "enum": ["WATCH", "WAIT", "KEEP", "SKIP"]},
        "levels": {"type": "integer", "minimum": 0, "maximum": 3},
        "rationale_th": {"type": "string"},
    },
}
PROMPT = """You are the read-only observer of a simulated BTCUSDT Spot strategy.
Use only the numeric snapshot supplied below. Do not use any tools or make trades.
Give a short explanation in Thai, mentioning the strongest evidence or uncertainty.
All fractions are decimal. imbalance is (buy-sell)/total, not the buy share.
Use taker_buy_share when discussing the percentage of buyer-initiated volume.
relative_volume is a multiple of the prior 36-window median.
At phase plan evaluate the next expiry window using volume, aggressive buying,
momentum, volatility, spread and round trip cost. WATCH means track the first
1 to N of the given levels, only when a rebound after a pullback looks credible
net of costs. Otherwise WAIT with levels=0. No obligation to watch a level.
At phase pre_entry re-evaluate the single approaching level NOW using the newest
closed candles and live bid/ask. Return KEEP with levels=1 to retain the alert
or SKIP with levels=0 if conditions have weakened or are uncertain.
Never add, resize, or move levels. Output only the requested JSON.
"""


def summarize(rows, end):
    """Build 37 trailing ten-minute bars ending at an exact minute."""
    if len(rows) != 370 or end % 60:
        raise ValueError("missing closed minutes")
    for i, row in enumerate(rows):
        expected = (end-22200+60*i)*1000
        if row[0] != expected or row[6] != expected+59999:
            raise ValueError("non-contiguous minute history")
        if not all(math.isfinite(float(row[k])) for k in (2,3,4,5,7,10)):
            raise ValueError("invalid candle")
    bars = []
    for offset in range(0,370,10):
        chunk = rows[offset:offset+10]
        bars.append(dict(high=max(float(r[2]) for r in chunk),
                         low=min(float(r[3]) for r in chunk),
                         close=float(chunk[-1][4]), base=sum(float(r[5]) for r in chunk),
                         quote=sum(float(r[7]) for r in chunk), buy=sum(float(r[10]) for r in chunk)))
    x = indicators(bars)
    if x is None:
        raise ValueError("invalid candle volume")
    return dict(closed_at_utc=end, relative_volume=round(math.exp(x[0]),5),
                imbalance=round(x[1],6), taker_buy_share=round((1+x[1])/2,6),
                close_vs_vwap=round(x[2],7),
                return_10m=round(x[3],7), atr14=round(atr14(bars),6),
                closes=[r["close"] for r in bars[-6:]],
                quote_volumes=[round(r["quote"],2) for r in bars[-6:]])


def candles(venue, end):
    base = feed.EXCHANGE[venue].split("exchangeInfo")[0]
    url = (base+"klines?symbol=BTCUSDT&interval=1m&limit=370"
           f"&startTime={(end-22200)*1000}&endTime={end*1000-1}")
    with urlopen(url, timeout=7) as response:
        return summarize(json.load(response),end)


def validate_answer(result, phase, maximum):
    if not isinstance(result,dict) or set(result) != set(SCHEMA["required"]):
        raise ValueError("invalid response shape")
    action, n = result["action"], result["levels"]
    allowed = {"WAIT": (0,), "WATCH": range(1,maximum+1)} if phase=="plan" else {
        "SKIP": (0,), "KEEP": (1,)}
    if type(n) is not int or action not in allowed or n not in allowed[action]:
        raise ValueError("invalid response action or size")
    reason = result["rationale_th"]
    if not isinstance(reason,str) or not reason.strip() or len(reason)>1000:
        raise ValueError("invalid response explanation")
    return result


def find_codex():
    path = shutil.which("codex.exe" if os.name=="nt" else "codex")
    if not path and os.name=="nt":
        candidates = (Path.home()/".vscode"/"extensions").glob(
            "openai.chatgpt-*/bin/windows-x86_64/codex.exe")
        path = max(candidates,key=lambda p:p.stat().st_mtime,default=None)
    if not path:
        raise ValueError("Codex CLI missing. Install Codex CLI and run codex login.")
    return str(path)


def ask_codex(*, phase, snapshot):
    """Independent, ephemeral call using the existing ChatGPT login."""
    with tempfile.TemporaryDirectory(prefix="volumtard-") as directory:
        schema = Path(directory)/"schema.json"
        schema.write_text(json.dumps(SCHEMA),encoding="utf-8")
        output = Path(directory)/"answer.json"
        cmd = [find_codex(),"exec","--ephemeral","--ignore-user-config",
               "--skip-git-repo-check","--model",MODEL,"--sandbox","read-only",
               "--disable","shell_tool","--disable","plugins","-c",'web_search="disabled"',
               "-c",'model_reasoning_effort="low"', "--output-schema",str(schema),
               "--output-last-message",str(output),"-"]
        payload = json.dumps(dict(phase=phase,**snapshot),default=str,allow_nan=False)
        proc = subprocess.run(cmd,input=PROMPT+payload,cwd=directory,
                              capture_output=True,encoding="utf-8",errors="replace",
                              creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0),timeout=42)
        if proc.returncode or not output.is_file():
            raise ValueError("Codex request failed. Check codex login status and usage limits.")
        return validate_answer(json.loads(output.read_text(encoding="utf-8")),
                               phase,len(snapshot["candidates"]))


def time_th(second):
    return datetime.fromtimestamp(second,THAI).isoformat(timespec="seconds")


def quote(db, venue, now):
    row = db.execute(
        "SELECT bid, ask FROM quotes WHERE venue=? AND received BETWEEN ? AND ? "
        "ORDER BY received DESC,id DESC LIMIT 1",(venue,now-3000,now)).fetchone()
    return tuple(row) if row else (None,None)


class Monitor:
    def __init__(self,db,venue,capital,rules,executor,market_db=None):
        self.db, self.venue, self.rules, self.executor = db,venue,rules,executor
        self.market_db = market_db if market_db is not None else db
        self.capital = dec(capital)
        self.boundary = None
        self.watch = []
        self.checked = set()
        self.pending = None
        self.context = None
        self.stale = False
        self.last_tick = None
        self.last_decision = None
        self.db.execute("""CREATE TABLE IF NOT EXISTS monitor_log(
            id INTEGER PRIMARY KEY,venue TEXT,t INTEGER,detail TEXT)""")

    def record(self,now,action,reason,**extra):
        event = dict(time_th=time_th(now),mode="monitor",venue=self.venue,model=MODEL,
                     action=action,reason=reason,valid_until_th=time_th(self.boundary+600),
                     watch=[asdict(o) for o in self.watch],**extra)
        self.last_decision = event
        self.db.execute("INSERT INTO monitor_log(venue,t,detail) VALUES(?,?,?)",
                        (self.venue,now,json.dumps(event,default=str,ensure_ascii=False)))
        self.db.commit()
        LOG.info("%s %s %s",action,reason,[str(o.price) for o in self.watch])

    def candidates(self,bid,ask,context):
        account = dict(E=self.capital,F=self.capital,D=self.capital,H=self.capital,count=0)
        if self.market_db.execute("SELECT 1 FROM sqlite_master WHERE name='paper_state'").fetchone():
            row = self.market_db.execute("SELECT state FROM paper_state WHERE venue=?", (self.venue,)).fetchone()
            if row:
                paper = json.loads(row[0])
                today = (self.boundary + 7*3600)//86400
                same_day = paper["day"] == today
                account.update(E=min(self.capital,dec(paper["equity"])),F=dec(paper["cash"]),
                               held=dec(paper["held"]),pending=bool(paper["orders"]),
                               H=dec(paper["peak"]),D=dec(paper["start_day"] if same_day else paper["equity"]),
                               count=paper["count"] if same_day else 0,halted=paper["halted"],
                               locked=same_day and paper["locked"],dust=paper["dust"])
                if self.capital < dec(paper["equity"]):
                    account["H"] -= dec(paper["equity"])-self.capital
                    account["D"] -= dec(paper["equity"])-self.capital
        self.max_risk = risk_budget(account["E"],account["D"],account["H"])
        market = dict(P=(bid+ask)/2,ask=ask,ATR14=context["atr14"],
                      c=cost(bid,ask),boundary=self.boundary)
        return plan(account,market,self.rules)

    def request(self,now,phase,orders,bid,ask,context):
        rate = cost(bid,ask)
        proposed = [dict(limit=o.price,qty=o.qty,stop=o.stop,
                         target_if_alone=target(o.price*o.qty,o.qty,o.stop,rate,self.rules.tick))
                    for o in orders]
        snapshot = dict(venue=self.venue,as_of=now,expires_at=self.boundary+600,
                        bid=bid,ask=ask,round_trip_fraction=rate,capital=self.capital,
                        candidates=proposed,**context)
        if phase=="pre_entry":
            snapshot["plan_context"] = self.context
        future = self.executor.submit(ask_codex,phase=phase,snapshot=snapshot)
        self.pending = (future,now,phase,orders,snapshot)
        self.record(now,"REVIEW",phase,snapshot=snapshot)

    def receive(self,now,bid,ask):
        future,started,phase,orders,snapshot = self.pending
        if now-started>50 or now>=snapshot["expires_at"]:
            self.pending = None
            self.watch = []
            self.record(now,"WAIT","expired_review")
            return
        if not future.done():
            return
        self.pending = None
        try:
            answer = validate_answer(future.result(),phase,len(orders))
        except (ValueError,TypeError,OSError,subprocess.SubprocessError) as exc:
            self.watch = []
            self.record(now,"WAIT",str(exc)[:200])
            return
        action = answer["action"]
        if phase=="plan":
            self.watch = orders[:answer["levels"]]
        elif action=="SKIP":
            self.watch = [o for o in self.watch if o != orders[0]]
        if action in ("WATCH","KEEP") and (ask<=orders[0].price or bid<=orders[0].stop):
            self.watch = []
            self.record(now,"WAIT","level_crossed_before_reply",model_answer=answer)
            return
        if not self.safe(bid,ask):
            self.watch = []
            self.record(now,"WAIT","risk_changed",model_answer=answer)
            return
        self.record(now,action,answer["rationale_th"],phase=phase,snapshot=snapshot,
                    requested_at_th=time_th(started),model_answer=answer,
                    reviewed_levels=[str(o.price) for o in orders])

    def safe(self,bid,ask):
        if not self.watch:
            return True
        rate = cost(bid,ask)
        risk = sum(o.qty*(o.price*(1+rate)-o.stop) for o in self.watch)
        return bid>self.watch[0].stop and risk<=self.max_risk

    def tick(self,now,bid,ask,context=None):
        boundary = now//600*600
        if self.boundary!=boundary:
            self.boundary = boundary
            self.watch = []
            self.checked.clear()
            self.pending = self.context = None
            self.last_decision = None
            self.stale = False
        if self.last_tick is not None and now-self.last_tick>5:
            self.pending = None
            self.watch = []
            self.record(now,"WAIT","observation_gap")
        self.last_tick = now
        if bid is None or ask is None or not 0<dec(bid)<=dec(ask):
            if not self.stale:
                self.record_gap(now)
            return
        self.stale = False
        bid,ask = dec(bid),dec(ask)
        if self.pending and self.pending[1]<now and ask<=self.pending[3][0].price:
            self.pending = None
            self.watch = []
            self.record(now,"WAIT","level_crossed_before_reply")
            return
        if self.pending:
            self.receive(now,bid,ask)
        if not self.context and context is not None:
            self.context = context
            orders = self.candidates(bid,ask,context)
            if orders:
                self.request(now,"plan",orders,bid,ask,context)
            else:
                self.record(now,"WAIT","budget_or_volatility")
            return
        if not self.safe(bid,ask):
            self.watch = []
            self.pending = None
            self.record(now,"WAIT","risk_changed")
            return
        for o in list(self.watch):
            if ask<=o.price:
                self.watch.remove(o)
                if self.pending and self.pending[3][0]==o:
                    self.pending = None
                self.record(now,"LEVEL_REACHED","observation_only",level=str(o.price))
            elif (ask<=o.price*(1+NEAR) and o.order_id not in self.checked
                  and self.pending is None and context is not None):
                self.checked.add(o.order_id)
                self.request(now,"pre_entry",[o],bid,ask,context)
                break

    def record_gap(self,now):
        self.stale = True
        self.watch = []
        self.pending = None
        self.record(now,"WAIT","invalid_or_stale_market")


def status_path(path,venue):
    return path.with_name(path.name+f".{venue}.monitor.json")


def read_status(path,venue):
    status = status_path(path,venue)
    if not status.exists():
        return dict(mode="monitor",status="not_started")
    result = json.loads(status.read_text(encoding="utf-8"))
    if result["status"]=="running" and time.time()-result["heartbeat"]>10:
        result["status"] = "stale"
    return result


def stop(path,venue):
    state = read_status(path,venue)
    if state["status"] not in ("running","stale"):
        return state
    status = status_path(path,venue)
    status.with_suffix(".stop").write_text(str(state["pid"]),encoding="ascii")
    return dict(status="stop_requested",pid=state["pid"])


async def monitor(venue,path,capital,duration):
    """Share the market collector and keep external calls off the feed event loop."""
    find_codex()
    status = status_path(path,venue)
    stop_file = status.with_suffix(".stop")
    pid = os.getpid()
    stop_file.unlink(missing_ok=True)
    current = dict(mode="monitor",model=MODEL,venue=venue,pid=pid,status="running",
                   capital=capital,decision=None)

    def publish():
        current["heartbeat"] = int(time.time())
        temp = status.with_suffix(".tmp")
        temp.write_text(json.dumps(current,default=str,ensure_ascii=False,indent=2),encoding="utf-8")
        try:
            temp.replace(status)
        except PermissionError:
            # A Windows reader can hold the status file open during replacement.
            LOG.warning("Status file busy, retrying on the next heartbeat")

    publish()
    worker = ThreadPoolExecutor(max_workers=1)
    collect_task = asyncio.create_task(feed.collect(venue,path))
    context_job = None
    try:
        deadline = time.monotonic()+duration if duration else None
        with (closing(sqlite3.connect(path,timeout=3)) as db,
              closing(sqlite3.connect(status.with_suffix(".sqlite"))) as log_db):
            db.execute("PRAGMA query_only=ON")
            observer = None
            now = last = retry = 0
            reference = None
            started = int(time.time())
            while deadline is None or time.monotonic()<deadline:
                if stop_file.exists() and stop_file.read_text(encoding="ascii")==str(pid):
                    break
                if collect_task.done():
                    await collect_task
                    break
                await asyncio.sleep(.1)
                now = int(time.time())
                if now==last:
                    continue
                last = now
                if observer is None:
                    meta = db.execute("SELECT value FROM metadata WHERE venue=?",(venue,)).fetchone()
                    latest = db.execute("SELECT max(received) FROM quotes WHERE venue=?",(venue,)).fetchone()[0]
                    if not meta or not latest or latest<started*1000:
                        current["feed"] = "waiting_for_quote"
                        publish()
                        continue
                    observer = Monitor(log_db,venue,capital,Rules.from_symbol(json.loads(meta[0])),
                                       worker,market_db=db)
                end = (now-2)//60*60
                if context_job and context_job.done():
                    try:
                        reference = context_job.result()
                        current.pop("history_error",None)
                    except (OSError,ValueError,KeyError,IndexError,TypeError) as exc:
                        current["history_error"] = str(exc)[:160]
                        retry = now+10
                    context_job = None
                valid_context = reference and reference["closed_at_utc"]==end
                if not valid_context and context_job is None and now>=retry:
                    context_job = asyncio.create_task(asyncio.to_thread(candles,venue,end))
                bid,ask = quote(db,venue,time.time_ns()//1_000_000)
                context = reference if valid_context and end>=now//600*600 else None
                if now%600<2:
                    context = None
                observer.tick(now,bid,ask,context)
                current.update(bid=bid,ask=ask,observed_at_th=time_th(now),
                               feed="live" if bid and ask else "stale",
                               next_review_th=time_th(now//600*600+602),
                               watch=[asdict(o) for o in observer.watch],
                               decision=observer.last_decision)
                publish()
        return current
    finally:
        collect_task.cancel()
        if context_job:
            context_job.cancel()
        await asyncio.gather(collect_task,return_exceptions=True)
        worker.shutdown(wait=False,cancel_futures=True)
        current.update(status="stopped",watch=[])
        publish()
        stop_file.unlink(missing_ok=True)
