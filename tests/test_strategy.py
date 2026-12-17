from decimal import Decimal as D
import pytest
from volumtard.features import features
from volumtard.model import fit, allow_plan
from volumtard.planner import plan, Rules

def test_gap_and_imbalance():
    rows = [dict(t=t, valid=True, close=100, high=100, low=100, base=1,
                 quote=100, buy=60) for t in range(22200)]
    assert features(rows, 22200) == pytest.approx([0,.2,0,0,0])
    assert features(rows[:-1]+[rows[-2]], 22200) is None

def test_cutoff_and_cost():
    x = [0.]*5
    s = [(t,t+602,x,.001) for t in range(0,90*86400,600)]
    assert fit(s+[(7775400,7776000,x,99.)],7776000).predict([x])[0] == pytest.approx(.001)
    assert not allow_plan(.003,.0025)
    assert not allow_plan(None,.0025)
    assert allow_plan(.0035,.0025)

@pytest.mark.parametrize("equity,count", [(100,0),(250,1),(400,2),(500,3)])
def test_ladder(equity, count):
    orders = plan(dict(E=equity,F=equity,D=equity,H=equity,count=0),
                  dict(P=100000,ask=100001,ATR14=600,c=.0025,boundary=600),
                  Rules())
    assert len(orders) == count
    if count == 3:
        assert [o.price for o in orders] == [99700,99400,99100]
        assert sum(o.price*o.qty for o in orders) == D("47.712")
