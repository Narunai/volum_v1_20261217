"""Simulated pending orders, partial fills, and a persistent cash ledger."""
from dataclasses import asdict
from decimal import Decimal as D
import json

from .planner import BUY_FEE, SLIP, Rules, cost, dec, quantize, risk_budget, target


class Paper:
    def __init__(self, db, venue, rules=None, capital="500", stress=False):
        self.db, self.venue = db, venue
        self.rules = rules or Rules()
        self.fee = BUY_FEE*(2 if stress else 1)
        self.slip = SLIP*(2 if stress else 1)
        self.initial = dec(capital)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS paper_state(venue TEXT PRIMARY KEY,state TEXT);
            CREATE TABLE IF NOT EXISTS paper_log(
                id INTEGER PRIMARY KEY, venue TEXT, ms INTEGER, kind TEXT, detail TEXT
            );
        """)
        existing = db.execute("SELECT state FROM paper_state WHERE venue=?",(venue,)).fetchone()
        if existing:
            self.s = json.loads(existing[0])
            if dec(self.s["initial"]) != self.initial or self.s["stress"] != stress:
                raise ValueError("Paper account already exists with a different capital or cost profile")
        else:
            self.s = dict(initial=capital,stress=stress,cash=str(capital),equity=str(capital),
                          start_day=str(capital),peak=str(capital),max_dd="0",held="0",value="0",
                          spent="0",net="0",cost="0",stop="0",budget="0",orders=[],count=0,day=None,
                          halted=False,locked=False,dust=False,exit=None,started=None,last_id=-1,
                          closed=0,plans=0,blocked_until=0,stage_ms=-1,seen_round=-1,
                          last_second=-1,plan_filled=False,unfilled=0,partial_fills=0,
                          fills=0,entry_cost="0",closed_net="0")

    def _log(self, ms, kind, **detail):
        self.db.execute("INSERT INTO paper_log(venue,ms,kind,detail) VALUES(?,?,?,?)",
                        (self.venue,ms,kind,json.dumps(detail,default=str)))

    def save(self):
        self.db.execute("REPLACE INTO paper_state VALUES(?,?)",
                        (self.venue,json.dumps(self.s,default=str)))
        self.db.commit()

    def _reserved(self):
        return sum((dec(o["remaining"])*dec(o["price"])*(1+self.fee)
                    for o in self.s["orders"]),D(0))

    def account(self):
        s = self.s
        return dict(E=dec(s["equity"]),F=dec(s["cash"])-self._reserved(),D=dec(s["start_day"]),
                    H=dec(s["peak"]),count=s["count"],held=dec(s["held"]),
                    pending=bool(s["orders"]),locked=s["locked"],halted=s["halted"],dust=s["dust"])

    def state(self):
        s = self.s
        qty = dec(s["held"])
        tp = target(dec(s["value"]),qty,dec(s["stop"]),dec(s["cost"]),self.rules.tick) if qty else None
        result = {k:s[k] for k in ("count","closed","plans","locked","halted","dust","last_second",
                                   "unfilled","partial_fills","fills","exit")}
        for key in ("equity","cash","max_dd","net","closed_net","stop"):
            result[key] = dec(s[key])
        return result | dict(held=qty,tp=tp,reserved=self._reserved(),
                             pending=sum(dec(o["remaining"])>0 for o in s["orders"]))

    def stage(self, orders, ms, estimate):
        s = self.s
        if not orders or s["orders"] or dec(s["held"]) or s["halted"] or s["locked"]:
            return
        if ms < s["blocked_until"] or ms >= orders[0].expires_at*1000:
            return
        if s["count"]+len(orders)>3 or sum(o.qty*o.price*(1+self.fee) for o in orders)>dec(s["cash"]):
            raise ValueError("Order set exceeds cash or the daily order limit")
        s["plan_filled"] = False
        s["stage_ms"] = ms
        s["orders"] = [asdict(o)|dict(remaining=o.qty) for o in orders]
        s["stop"] = orders[0].stop
        s["cost"] = estimate
        s["budget"] = risk_budget(dec(s["equity"]),dec(s["start_day"]),dec(s["peak"]))
        s["plans"] += 1
        self._log(ms,"plan",orders=s["orders"])

    def _cancel(self, ms, reason):
        s = self.s
        if s["orders"]:
            if not s["plan_filled"]:
                s["unfilled"] += 1
            self._log(ms,"cancel",reason=reason,
                      remaining=[o["order_id"] for o in s["orders"] if dec(o["remaining"])])
            s["orders"] = []

    def expire(self, boundary):
        if self.s["orders"] and boundary >= self.s["orders"][0]["expires_at"]:
            self._cancel(boundary*1000,"expiry")
            self.save()

    def _new_day(self, second):
        day = (second+7*3600)//86400
        s = self.s
        if s["day"] is not None and s["day"] != day:
            self._cancel(second*1000,"day_change")
        if s["day"] != day:
            s.update(day=day,count=0,locked=False,start_day=s["equity"])

    def on_trade(self, trade, received_ms):
        s = self.s
        # Both timestamps must be within the lifespan of the pending order.
        if received_ms <= s["stage_ms"] or trade["T"] <= s["stage_ms"] or trade["t"] <= s["last_id"]:
            return
        self._new_day(received_ms//1000)
        if s["exit"] or not s["orders"] or not trade["m"]:
            return
        if received_ms >= s["orders"][0]["expires_at"]*1000:
            self._cancel(received_ms,"expiry")
            return
        sell_price, available = dec(trade["p"]),dec(trade["q"])
        for order in s["orders"]:
            price, left = dec(order["price"]),dec(order["remaining"])
            if not left or sell_price >= price or available <= 0:
                continue
            if left == dec(order["qty"]):
                if s["count"] >= 3:
                    continue
                s["count"] += 1
            qty = min(left,available)
            amount = qty*price
            charged = amount*(1+self.fee)
            if not dec(s["held"]):
                s["started"] = received_ms
            s["cash"] = dec(s["cash"])-charged
            s["held"] = dec(s["held"])+qty
            s["last_fill_ms"] = received_ms
            s["value"] = dec(s["value"])+amount
            s["spent"] = dec(s["spent"])+charged
            s["entry_cost"] = dec(s["entry_cost"])+charged
            order["remaining"] = left-qty
            available -= qty
            s["plan_filled"] = True
            s["fills"] += 1
            s["partial_fills"] += qty < left
            self._log(received_ms,"buy",id=order["order_id"],trade=trade["t"],qty=qty,price=price)
        s["last_id"] = trade["t"]
        if dec(s["held"]) and sell_price <= dec(s["stop"]):
            self._request_exit(received_ms,"stop_trade")
        self.save()

    def _request_exit(self, ms, reason):
        if self.s["exit"] is None:
            self.s["exit"] = reason
        if reason in ("market_gap","stop_trade"):
            self.s["fresh_after"] = max(ms,self.s.get("fresh_after",0))
        self._cancel(ms,reason)
        self.s["blocked_until"] = (ms//600000+1)*600000

    def _sell(self, ms, bid, available, quote_ms):
        s = self.s
        if quote_ms < max(s.get("fresh_after",0),s.get("last_fill_ms",0)):
            return
        if quote_ms == s.get("exit_quote"):
            available -= dec(s["exit_used"])
        held = dec(s["held"])
        qty = quantize(min(held,available),self.rules.market_step or self.rules.step)
        price = bid*(1-self.slip)
        if qty <= 0 or qty < self.rules.market_min_qty or qty*price < self.rules.market_min_value:
            s["dust"] = held*price < self.rules.market_min_value or held < self.rules.step
            return
        s["dust"] = False
        used = dec(s["exit_used"]) if quote_ms == s.get("exit_quote") else D(0)
        s.update(exit_quote=quote_ms,exit_used=used+qty)
        proceeds = price*qty*(1-self.fee)
        basis = dec(s["spent"])*qty/held
        pnl = proceeds-basis
        s["net"] = dec(s["net"])+pnl
        s["cash"] = dec(s["cash"])+proceeds
        s["spent"] = dec(s["spent"])-basis
        s["value"] = dec(s["value"])*(held-qty)/held
        s["held"] = held-qty
        self._log(ms,"sell",qty=qty,price=price,net=pnl,reason=s["exit"])
        if not s["held"]:
            s["closed"] += 1
            s["closed_net"] = s["net"]
            s.update(exit=None,started=None,stop="0",entry_cost="0",spent="0",value="0",
                     fresh_after=0,last_fill_ms=0)

    def tick(self, row):
        s = self.s
        second = row["t"]
        if second <= s["last_second"]:
            return
        ms = (second+1)*1000
        self._new_day(second)
        s["last_second"] = second
        if s["orders"] and ms >= s["orders"][0]["expires_at"]*1000:
            self._cancel(ms,"expiry")
        if s["orders"] and ms < s["stage_ms"]:
            self.save()
            return
        if not row["valid"]:
            self._cancel(ms,"market_gap")
            if dec(s["held"]):
                self._request_exit(ms,"market_gap")
            self.save()
            return
        bid,ask = dec(row["bid"]),dec(row["ask"])
        qty = dec(s["held"])
        eq = dec(s["cash"])+qty*bid*(1-self.slip)*(1-self.fee)
        peak = max(dec(s["peak"]),eq)
        s["equity"],s["peak"] = eq,peak
        s["max_dd"] = max(dec(s["max_dd"]),peak-eq)
        if peak-eq >= 25:
            s["halted"] = True
        if dec(s["start_day"])-eq >= 3:
            s["locked"] = True
        if s["halted"] or s["locked"]:
            self._request_exit(ms,"drawdown" if s["halted"] else "daily_loss")
        if s["orders"] or qty:
            estimate = cost(bid,ask,self.fee,self.slip)
            pending_value = sum(dec(o["price"])*dec(o["remaining"]) for o in s["orders"])
            pending_qty = sum(dec(o["remaining"]) for o in s["orders"])
            stop = dec(s["stop"])
            combined = (pending_value+dec(s["value"]))*(1+estimate) - stop*(pending_qty+qty)
            if combined > dec(s["budget"]):
                self._cancel(ms,"cost_increase")
            if qty and dec(s["value"])*(1+estimate)-stop*qty > dec(s["budget"]):
                self._request_exit(ms,"cost_increase")
        if qty:
            if bid <= dec(s["stop"]):
                self._request_exit(ms,"stop")
            elif bid >= self.state()["tp"]:
                self._request_exit(ms,"target")
            elif ms >= s["started"]+3600000:
                self._request_exit(ms,"time_limit")
            if s["exit"]:
                self._sell(ms,bid,dec(row["bid_qty"]),row.get("quote_ms") or ms)
                s["equity"] = dec(s["cash"])+dec(s["held"])*bid*(1-self.slip)*(1-self.fee)
        else:
            s["exit"] = None
        self.save()
