"""Download verifiable, venue-separated BTCUSDT historical datasets."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import shutil
from time import sleep
from urllib.error import HTTPError
from urllib.request import urlopen

PUBLIC = "https://data.binance.vision/data/spot"
TARDIS = "https://datasets.tardis.dev/v1/binance"
TH = "https://api.binance.th/api/v1"


def fetch(url, path=None, checksum=None):
    """Resume at the file boundary and publish only completed, verified files."""
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_file() and (checksum is None or sha256(path) == checksum):
            return path.stat().st_size
    for attempt in range(4):
        try:
            with urlopen(url, timeout=30) as response:
                if path is None:
                    return response.read()
                temp = path.with_suffix(path.suffix+".part")
                with temp.open("wb") as output:
                    shutil.copyfileobj(response,output,1024*1024)
                length = response.headers.get("Content-Length")
                if length and int(length) != temp.stat().st_size:
                    raise ValueError("incomplete response")
            if checksum and sha256(temp) != checksum:
                raise ValueError("SHA-256 mismatch")
            if path.suffix == ".gz":
                with gzip.open(temp,"rb") as sample:
                    if not sample.readline().startswith(b"exchange,symbol,"):
                        raise ValueError("unexpected Tardis header")
            temp.replace(path)
            return path.stat().st_size
        except HTTPError as exc:
            if exc.code not in (429,500,502,503,504) or attempt==3:
                raise
            wait = exc.headers.get("Retry-After")
            sleep(min(120,int(wait)) if wait and wait.isdigit() else 3*(attempt+1))
        except (OSError,ValueError):
            if attempt==3:
                raise
            sleep(2*(attempt+1))


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream,"sha256").hexdigest()


def stamp(day):
    return int(datetime.combine(day,datetime.min.time(),timezone.utc).timestamp())*1000


def months(start,end):
    current = start.replace(day=1)
    while current < end:
        following = (current+timedelta(days=32)).replace(day=1)
        yield current,following
        current = following


def archive_jobs(start,end,root):
    for month,following in months(start,end):
        left,right = max(month,start),min(following,end)
        if left == month and right == following:
            periods = [("monthly",month.strftime("%Y-%m"),(following-month).days)]
        else:
            periods = [("daily",str(left+timedelta(days=i)),1) for i in range((right-left).days)]
        for size,period,days in periods:
            relative = f"{size}/klines/BTCUSDT/1s/BTCUSDT-1s-{period}.zip"
            yield f"{PUBLIC}/{relative}",root/"binance-global-1s"/relative,days


def get_archive(job):
    url,path,days = job
    try:
        hash_path = path.with_suffix(".zip.CHECKSUM")
        fetch(url+".CHECKSUM",hash_path)
        expected = hash_path.read_text(encoding="ascii").split()[0]
        size = fetch(url,path,expected)
        return dict(file=path.name,days=days,bytes=size,sha256=expected)
    except (OSError,ValueError) as exc:
        return dict(file=path.name,error=str(exc))


def tardis_jobs(start,end,root):
    for day,_ in months(start,end):
        if day < start:
            continue
        for kind in ("trades","quotes"):
            file = root/"tardis-binance-global"/str(day)/f"{kind}.csv.gz"
            yield f"{TARDIS}/{kind}/{day:%Y/%m/%d}/BTCUSDT.csv.gz",file


def get_tardis(job):
    url,path = job
    try:
        size = fetch(url,path)
        return dict(file=f"{path.parent.name}/{path.name}",bytes=size)
    except (OSError,ValueError) as exc:
        return dict(file=f"{path.parent.name}/{path.name}",error=str(exc))


def th_rows(path,url,validate):
    path.parent.mkdir(parents=True,exist_ok=True)
    if path.is_file():
        with gzip.open(path,"rt") as stream:
            rows = json.load(stream)
    else:
        rows = json.loads(fetch(url))
        validate(rows)
        temp = path.with_suffix(".gz.part")
        with gzip.open(temp,"wt",compresslevel=5) as stream:
            json.dump(rows,stream,separators=(",",":"))
        temp.replace(path)
    validate(rows)
    return rows


def th_kline(start,end,root):
    for left in range(stamp(start),stamp(end),60_000*1000):
        right = min(left+60_000*1000,stamp(end))
        yield left,right,root/"binance-th-1m"/f"{left}.json.gz"


def get_th_kline(job):
    left,right,path = job
    expected = (right-left)//60_000
    url = (f"{TH}/klines?symbol=BTCUSDT&interval=1m&startTime={left}"
           f"&endTime={right-1}&limit={expected}")

    def validate(rows):
        if (not isinstance(rows,list) or len(rows)!=expected
                or any(int(row[0])!=left+i*60_000 for i,row in enumerate(rows))):
            raise ValueError("incomplete or noncontiguous 1-minute bars")

    try:
        rows = th_rows(path,url,validate)
        return dict(file=path.name,bars=len(rows),start_ms=left,end_ms=right)
    except (OSError,ValueError) as exc:
        return dict(file=path.name,error=str(exc))


def th_trade_jobs(start,end,root):
    # A five-minute sample per month. Pagination uses aggregate trade IDs.
    for day in sorted({start}|{d for d,_ in months(start,end) if start<=d<end}):
        yield day,root/"binance-th-trade-samples"/f"{day}.json.gz"


def get_th_trades(job):
    day,path = job
    left,right = stamp(day),stamp(day)+300_000
    base = f"{TH}/aggTrades?symbol=BTCUSDT&limit=1000"

    def validate(rows):
        if not isinstance(rows,list) or not rows:
            raise ValueError("no historical trades")
        for i,row in enumerate(rows):
            if not left<=row["T"]<right or i and row["a"]!=rows[i-1]["a"]+1:
                raise ValueError("trade outside window or gap in trade IDs")

    try:
        if path.exists():
            with gzip.open(path,"rt") as stream:
                rows = json.load(stream)
            validate(rows)
        else:
            rows = json.loads(fetch(base+f"&startTime={left}&endTime={right-1}"))
            if not isinstance(rows,list):
                raise ValueError("unexpected response")
            while len(rows) and len(rows)%1000==0 and rows[-1]["T"]<right:
                page = json.loads(fetch(base+f"&fromId={rows[-1]['a']+1}"))
                if not isinstance(page,list):
                    raise ValueError("unexpected pagination response")
                rows += [r for r in page if r["T"]<right]
                if len(page)<1000 or page[-1]["T"]>=right:
                    break
                sleep(.15)
            validate(rows)
            path.parent.mkdir(parents=True,exist_ok=True)
            temp = path.with_suffix(".gz.part")
            with gzip.open(temp,"wt") as stream:
                json.dump(rows,stream,separators=(",",":"))
            temp.replace(path)
        return dict(file=path.name,trades=len(rows),start_ms=left,end_ms=right)
    except (OSError,ValueError,IndexError) as exc:
        return dict(file=path.name,error=str(exc))


def save_manifest(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp = path.with_suffix(".json.part")
    temp.write_text(json.dumps(data,indent=2),encoding="utf-8")
    temp.replace(path)


def download(source,start,end,root):
    sources = {
        "global": (archive_jobs,get_archive,4),
        "tardis": (tardis_jobs,get_tardis,3),
        "th": (th_kline,get_th_kline,5),
        "th-trades": (th_trade_jobs,get_th_trades,2),
    }
    jobs,func,workers = sources[source]
    report = dict(source=source,start=str(start),end_exclusive=str(end),files=[])
    manifest = root/f"{source}-manifest.json"
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for n,item in enumerate(pool.map(func,jobs(start,end,root)),1):
            report["files"].append(item)
            if n==1 or n%10==0 or "error" in item:
                save_manifest(manifest,report)
                print(source,n,item,flush=True)
    report["downloaded"] = sum("error" not in item for item in report["files"])
    report["failed"] = len(report["files"])-report["downloaded"]
    save_manifest(manifest,report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source",choices=["global","tardis","th","th-trades"])
    parser.add_argument("--start",required=True,type=date.fromisoformat)
    parser.add_argument("--end",required=True,type=date.fromisoformat)
    parser.add_argument("--root",type=Path,default=Path("data/history"))
    args = parser.parse_args()
    if args.end<=args.start:
        parser.error("--end must be after --start")
    result = download(args.source,args.start,args.end,args.root)
    print(json.dumps({k:v for k,v in result.items() if k!="files"},indent=2))
    if result["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
