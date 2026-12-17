import sqlite3
from volumtard.run import eligible, replay, demo

def test_gate():
    assert eligible(100,1,.1,2,24.99)
    assert not eligible(100,1,0,2,20)
    assert not eligible(100,1,.1,2,25)

def test_empty_and_demo():
    assert replay(sqlite3.connect(":memory:"),"th")["status"] == "insufficient_data"
    result = demo()
    assert result["plans"] == 1
    assert result["count"] == 3
    assert result["closed"] == 1
    assert result["net"] > 0
