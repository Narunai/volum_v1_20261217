import sqlite3
from concurrent.futures import Future

import pytest

from volumtard.monitor import Monitor, summarize, validate_answer
from volumtard.planner import Rules

def answer(action="WATCH", count=2):
    return dict(action=action, levels=count, rationale_th="ทดสอบ")

class Immediate:
    def __init__(self):
        self.inputs = []

    def submit(self, fn, **kwargs):
        self.inputs.append(kwargs)
        result = Future()
        result.set_result(answer() if kwargs["phase"]=="plan" else answer("KEEP",1))
        return result

def monitor():
    db = sqlite3.connect(":memory:")
    executor = Immediate()
    class TestMonitor(Monitor):
        def tick(self, now, bid, ask):
            super().tick(now,bid,ask,{"atr14":600})
    return TestMonitor(db, "th", "500", Rules(), executor), executor

def test_monitor_initial_and_next_round_no_paper_writes():
    m, executor = monitor()
    m.tick(712, "99999", "100001")
    m.tick(713, "99999", "100001")
    assert len(m.watch) == 2
    assert m.watch[0].price == 99700
    m.tick(714, "99749", "99750")
    m.tick(715, "99749", "99750")
    assert [r["phase"] for r in executor.inputs] == ["plan","pre_entry"]
    m.tick(716, "99749", "99750")
    assert len(executor.inputs) == 2
    m.tick(1202, "99999", "100001")
    assert not m.watch
    assert len(executor.inputs) == 3
    assert not m.db.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'paper_%'").fetchone()

def test_obsolete_or_late_answer_cannot_activate():
    m, executor = monitor()
    m.tick(1198, "99999", "100001")
    m.tick(1202, "99999", "100001")
    assert not m.watch
    m.tick(1265, "99999", "100001")
    assert not m.watch

def test_entry_crossed_before_reply_is_skipped():
    m, _ = monitor()
    m.tick(602, "99999", "100001")
    m.tick(603, "99999", "100001")
    m.tick(604, "99749", "99750")
    m.tick(605, "99699", "99700")
    assert all(o.price != 99700 for o in m.watch)

def test_invalid_quote_cancels_watch_and_rejects_pending_result():
    m, _ = monitor()
    m.tick(602, "99999", "100001")
    m.tick(603, None, None)
    m.tick(604, "99999", "100001")
    assert not m.watch

def test_invalid_output_is_rejected():
    for a in (answer("BUY",1),answer("WATCH",4),answer("WAIT",2),answer("WATCH",True)):
        with pytest.raises(ValueError):
            validate_answer(a, "plan", 3)

def test_market_context_requires_complete_closed_candles():
    candles = [[i*60000,100,101,99,100,1,i*60000+59999,100,1,0.6,60]
               for i in range(370)]
    assert summarize(candles,22200)["imbalance"] == pytest.approx(.2)
    assert summarize(candles,22200)["taker_buy_share"] == pytest.approx(.6)
    with pytest.raises(ValueError):
        summarize(candles[:-1],22200)
    with pytest.raises(ValueError):
        summarize(candles[1:]+[candles[-1]],22200)

def test_expired_review_does_not_resume_on_price_recovery():
    m, executor = monitor()
    delayed = Future()
    executor.submit = lambda *args,**kwargs: delayed
    m.tick(602, "99999", "100001")
    m.tick(603, "99690", "99691")
    delayed.set_result(answer())
    m.tick(604, "99999", "100001")
    assert not m.watch

def test_decline_near_entry_and_duplicate_suppression():
    m, executor = monitor()
    m.tick(602, "99999", "100001")
    m.tick(603, "99999", "100001")
    declined = Future()
    declined.set_result(answer("SKIP",0))
    executor.submit = lambda *args,**kwargs: declined
    m.tick(604, "99749", "99750")
    m.tick(605, "99749", "99750")
    assert [o.price for o in m.watch] == [99400]
    assert m.last_decision["action"] == "SKIP"

def test_monitor_can_read_account_during_market_write(tmp_path):
    path = tmp_path/"market.db"
    writer = sqlite3.connect(path)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("CREATE TABLE activity(t)")
    writer.execute("INSERT INTO activity VALUES(1)")
    with sqlite3.connect(path) as reader, sqlite3.connect(":memory:") as journal:
        reader.execute("PRAGMA query_only=ON")
        m = Monitor(journal,"th","500",Rules(),Immediate(),reader)
        m.tick(602,"99999","100001",dict(atr14=600))
        assert m.last_decision["action"] == "REVIEW"
    writer.close()
