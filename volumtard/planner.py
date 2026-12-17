"""Budget an entire set of pending orders before any fill."""
from dataclasses import dataclass
from decimal import Decimal as D, ROUND_FLOOR, ROUND_CEILING

BUY_FEE = D(".001")
SLIP = D(".0001")


def dec(value):
    return D(str(value))


def quantize(value, increment, rounding=ROUND_FLOOR):
    return (value/increment).to_integral_value(rounding=rounding)*increment if increment else value


@dataclass(frozen=True)
class Rules:
    tick: D = D(".01")
    step: D = D(".00001")
    min_qty: D = D(".00001")
    min_value: D = D("5")
    max_qty: D = D("9000")
    min_price: D = D(".01")
    max_price: D = D("1000000")
    market_step: D = D(0)
    market_min_qty: D = D(0)
    market_min_value: D = D("5")
    market_max_qty: D = D("9000")
    max_value: D = D(0)

    @classmethod
    def from_symbol(cls, info):
        filters = {f["filterType"]:f for f in info["filters"]}
        p,q = filters["PRICE_FILTER"],filters["LOT_SIZE"]
        m = filters.get("MARKET_LOT_SIZE",q)
        n = filters.get("NOTIONAL",filters.get("MIN_NOTIONAL",{}))
        minimum = dec(n.get("minNotional",0))
        return cls(dec(p["tickSize"]),dec(q["stepSize"]),dec(q["minQty"]),minimum,
                   dec(q["maxQty"]),dec(p["minPrice"]),dec(p["maxPrice"]),
                   dec(m["stepSize"]),dec(m["minQty"]),
                   minimum if n.get("applyMinToMarket",n.get("applyToMarket",False)) else D(0),
                   dec(m["maxQty"]),dec(n.get("maxNotional",0)))


@dataclass(frozen=True)
class Order:
    order_id: str
    price: D
    qty: D
    stop: D
    expires_at: int


def cost(bid, ask, fee=BUY_FEE, slip=SLIP):
    return 2*fee + max(D(".0005"),(ask-bid)/((ask+bid)/2)+2*slip)


def risk_budget(equity, start_day, peak):
    return max(D(0),min(equity*D(".002"), D(1), D(3)-max(D(0),start_day-equity),
                        D(25)-(peak-equity)))


def plan(account, market, rules):
    if any(account.get(k) for k in ("held","pending","locked","halted","dust")):
        return []
    E,F,day,peak = (dec(account[k]) for k in ("E","F","D","H"))
    P,ask,atr,c = (dec(market[k]) for k in ("P","ask","ATR14","c"))
    if P <= 0 or ask <= 0 or not 0 <= c < 1:
        return []
    budget = min(D(".10")*E,D(50),F/(1+c))
    risk = risk_budget(E,day,peak)
    gap = max(D(".003"),atr/(2*P))
    minimum = max(D(15),rules.min_value)
    stop = quantize(P*(1-5*gap),rules.tick)
    if risk <= 0 or gap > D(".01") or stop < rules.min_price:
        return []
    boundary = market["boundary"]
    for n in range(min(3-account["count"],int(budget//minimum)),0,-1):
        levels = [quantize(P*(1-i*gap),rules.tick) for i in range(1,n+1)]
        if not stop < levels[-1] or levels[0] >= ask or len(set(levels)) != n:
            continue
        if rules.max_price and levels[0] > rules.max_price:
            continue
        exposure = sum(levels)
        loss_unit = sum(p-stop+c*p for p in levels)
        quantity = quantize(min(budget/exposure,risk/loss_unit,rules.max_qty),rules.step)
        exit_qty = quantize(quantity,rules.market_step)
        if quantity < rules.min_qty or quantity*levels[-1] < minimum:
            continue
        if exit_qty < rules.market_min_qty or exit_qty*stop < rules.market_min_value:
            continue
        if rules.max_value and quantity*levels[0] > rules.max_value:
            continue
        return [Order(f"{boundary}-{i}",p,quantity,stop,boundary+600)
                for i,p in enumerate(levels,1)]
    return []


def target(value, qty, stop, c, tick):
    loss = value*(1+c)-stop*qty
    return quantize((value*(1+c)+D("1.5")*loss)/qty,tick,ROUND_CEILING)
