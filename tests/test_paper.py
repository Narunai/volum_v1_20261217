import sqlite3
from decimal import Decimal as D
from volumtard.planner import plan, Rules
from volumtard.paper import Paper

def staged(db):
    p = Paper(db, "th")
    orders = plan(p.account(), dict(P=100000,ask=100001,ATR14=600,c=.0025,boundary=600), Rules())
    p.stage(orders, 602000, D(".0025"))
    return p

def test_no_immediate_fill():
    p = staged(sqlite3.connect(":memory:"))
    assert p.state()["held"] == 0
    assert p.state()["tp"] is None
    p.expire(1200)
    assert p.state()["reserved"] == 0

def test_partial_restart():
    db = sqlite3.connect(":memory:")
    p = staged(db)
    event = dict(t=5, T=604000, p="99699", q=".00008", m=True)
    p.on_trade(event, 604001)
    p = Paper(db, "th")
    p.on_trade(event, 604001)
    p.expire(1200)
    assert p.state()["held"] == D(".00008")
    assert p.state()["count"] == 1
    assert p.state()["reserved"] == 0

def test_full_plan():
    p = staged(sqlite3.connect(":memory:"))
    p.on_trade(dict(t=5,T=604000,p="99090",q=".001",m=True),604001)
    assert p.state()["held"] == D(".00048")
    assert p.state()["tp"] == D("101371.25")
    p.tick(dict(t=605,bid="98000",ask="98001",valid=True,bid_qty="1"))
    assert p.state()["held"] == 0
    assert p.state()["net"] < -D(".55")

def test_touch_does_not_fill_and_volume_not_reused():
    p = staged(sqlite3.connect(":memory:"))
    p.on_trade(dict(t=5,T=604000,p="99700",q="1",m=True),604001)
    assert p.state()["held"] == 0
    p.on_trade(dict(t=6,T=604001,p="99000",q=".00017",m=True),604002)
    assert p.state()["held"] == D(".00017")
    assert p.state()["count"] == 2

def test_repeated_quote_size_and_gap_exit():
    p = staged(sqlite3.connect(":memory:"))
    p.on_trade(dict(t=5,T=604000,p="99090",q=".001",m=True),604001)
    p.tick(dict(t=605,valid=False))
    quote = dict(t=606,bid="98000",ask="98001",valid=True,bid_qty=".00016",quote_ms=605999)
    p.tick(quote)
    assert p.state()["held"] == D(".00048")
    p.tick(dict(quote,t=607,quote_ms=606010))
    p.tick(dict(quote,t=608,quote_ms=606010))
    assert p.state()["held"] == D(".00032")

def test_cost_expansion_after_expiry():
    p = staged(sqlite3.connect(":memory:"))
    p.on_trade(dict(t=5,T=604000,p="99090",q=".001",m=True),604001)
    p.expire(1200)
    p.tick(dict(t=1201,bid="99500",ask="103500",valid=True,bid_qty="1"))
    assert p.state()["held"] == 0

def test_ticks_and_trades_before_activation():
    db = sqlite3.connect(":memory:")
    p = Paper(db,"th")
    orders = plan(p.account(),dict(P=100000,ask=100001,ATR14=600,c=.0025,boundary=600),Rules())
    p.stage(orders,604000,D(".0025"))
    p.tick(dict(t=602,valid=False))
    p.on_trade(dict(t=5,T=603500,p="99000",q="1",m=True),604100)
    assert p.state()["pending"] == 3
    assert p.state()["held"] == 0
    p.on_trade(dict(t=6,T=604900,p="97000",q="1",m=True),604901)
    p.tick(dict(t=604,bid="100000",ask="100001",valid=True,bid_qty="1",quote_ms=604010))
    assert p.state()["held"] == D(".00048")
    p.tick(dict(t=605,bid="97000",ask="97001",valid=True,bid_qty="1",quote_ms=605000))
    assert p.state()["held"] == 0
    assert p.state()["net"] < 0
