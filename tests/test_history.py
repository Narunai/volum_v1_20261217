from datetime import date
import gzip
import sqlite3
import zipfile

import pytest

from volumtard.historical import archive_jobs, stamp, tardis_jobs, th_kline
from volumtard.historical_features import build_proxy
from volumtard.historical_probe import delayed_receipt_seconds, load_day


def test_annual_boundaries(tmp_path):
    start,end = date(2025,12,17),date(2026,12,17)
    jobs = list(archive_jobs(start,end,tmp_path))
    assert len(jobs) == 42
    assert sum(days for _,_,days in jobs) == 365
    samples = list(tardis_jobs(start,end,tmp_path))
    assert len(samples) == 24
    th = list(th_kline(start,end,tmp_path))
    assert sum((right-left)//60000 for left,right,_ in th) == 525600


def test_missing_second_rejected(tmp_path):
    start,end = date(2026,11,1),date(2026,11,2)
    _,path,_ = next(archive_jobs(start,end,tmp_path))
    path.parent.mkdir(parents=True)
    t = stamp(start)*1000
    with zipfile.ZipFile(path,"w") as archive:
        archive.writestr(path.stem+".csv",
                         f"{t},100,100,100,100,1,0,100,1,1,100,0\n"
                         f"{t+2000000},100,100,100,100,1,0,100,1,1,100,0\n")
    with pytest.raises(ValueError,match="expected second"):
        build_proxy(tmp_path,start,end)
    assert not (tmp_path/"binance-global-proxy-samples.jsonl.gz").exists()


def test_import_preserves_aggressor_and_received_time(tmp_path):
    day = date(2026,11,1)
    now = stamp(day)*1000
    with gzip.open(tmp_path/"trades.csv.gz","wt") as f:
        f.write("exchange,symbol,timestamp,local_timestamp,id,side,price,amount\n")
        for i,side in enumerate(("buy","sell","unknown"),1):
            f.write(f"binance,BTCUSDT,{now+i},{now+2000+i},{i},{side},100,.001\n")
        f.write(f"binance,BTCUSDT,{now+4},{now+3000001},4,sell,100,.001\n")
    with gzip.open(tmp_path/"quotes.csv.gz","wt") as f:
        f.write("exchange,symbol,timestamp,local_timestamp,ask_amount,ask_price,bid_price,bid_amount\n")
        f.write(f"binance,BTCUSDT,{now},{now+2000},1,101,99,2\n")
    with sqlite3.connect(":memory:") as db:
        counts = load_day(db,tmp_path,day)
        assert counts["unique_trades"] == 3
        assert counts["unknown_side"] == 1
        assert [tuple(r) for r in db.execute("SELECT received,maker FROM trades ORDER BY id")] == [
            (stamp(day)+2,0),(stamp(day)+2,1),(stamp(day)+3000,1)]
        assert delayed_receipt_seconds(db) == {stamp(day)//1000+3}
