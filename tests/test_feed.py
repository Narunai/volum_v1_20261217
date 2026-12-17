import sqlite3
from volumtard.feed import ingest, finalize, seconds

def test_duplicate_and_late():
    db = sqlite3.connect(":memory:")
    trade = dict(e="trade", s="BTCUSDT", t=7, T=1000, p="100", q="2", m=False)
    quote = dict(s="BTCUSDT", u=1, b="99.99", a="100.01", B="1", A="1")
    assert ingest(db, "th", quote, 1000) == "ok"
    assert [ingest(db, "th", trade, t) for t in (1100, 1200)] == ["ok", "duplicate"]
    finalize(db, "th", 1)
    assert ingest(db, "th", dict(trade, t=8), 610000) == "late"
    row, = seconds(db, "th", 1, 2)
    assert row["quote"] == 200
    assert row["valid"]
