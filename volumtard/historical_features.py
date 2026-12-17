"""Verify downloaded Binance 1s bars and build a trade-price training proxy."""
import argparse
from bisect import bisect_left
from collections import deque
import csv
from datetime import date, datetime, timezone
import gzip
import io
import json
from pathlib import Path
import zipfile

from .features import indicators
from .historical import archive_jobs, save_manifest, stamp
from .model import TRAIN_SECONDS, fit


def archive_rows(path):
    with zipfile.ZipFile(path) as archive:
        with archive.open(path.stem+".csv") as raw:
            yield from csv.reader(io.TextIOWrapper(raw,encoding="ascii"))


def build_proxy(root, start, end):
    """Aggregate closed 10-minute features. Use as-of last trades for labels."""
    bars = deque(maxlen=37)
    rows = 0
    left = stamp(start)//1000
    expected = left
    samples = 0
    previous_point = pending = None
    output = root/"binance-global-proxy-samples.jsonl.gz"
    temporary = output.with_suffix(".gz.part")
    with gzip.open(temporary,"wt",compresslevel=4) as destination:
        for _,path,days in archive_jobs(start,end,root):
            row_count = 0
            for row in archive_rows(path):
                timestamp = int(row[0])
                second = timestamp//(1_000_000 if timestamp>=10**15 else 1000)
                if second != expected:
                    raise ValueError(f"{path.name}: expected second {expected}, got {second}")
                pos = second%600
                close = float(row[4])
                if pos==0:
                    high,low = float(row[2]),float(row[3])
                    base = quote = bought = 0.0
                else:
                    high,low = max(high,float(row[2])),min(low,float(row[3]))
                base += float(row[5])
                quote += float(row[7])
                bought += float(row[10])
                if pos==1 and pending is not None:
                    signal_time,signal_x = pending
                    if previous_point and previous_point[0]+600==signal_time:
                        old_t,old_x,old_price = previous_point
                        destination.write(json.dumps([old_t,signal_time+2,old_x,close/old_price-1])+"\n")
                        samples += 1
                    previous_point = signal_time,signal_x,close
                if pos==599:
                    bars.append(dict(high=high,low=low,close=close,base=base,quote=quote,buy=bought))
                    x = indicators(list(bars))
                    pending = (second+1,x) if x is not None else None
                expected += 1
                row_count += 1
            if row_count != days*86400:
                raise ValueError(f"{path.name}: expected {days*86400} rows, got {row_count}")
            rows += row_count
            print(path.name,row_count,"verified",flush=True)
    if expected!=stamp(end)//1000:
        raise ValueError("data does not reach the requested end")
    temporary.replace(output)
    result = dict(file=output.name,start=str(start),end_exclusive=str(end),seconds=rows,
                  samples=samples,target="last trade observed in 1s bars, not bid/ask midpoint")
    save_manifest(root/"global-verified.json",result)
    return result


def screen_proxy(root):
    """Count daily walk-forward forecasts above an illustrative cost hurdle."""
    with gzip.open(root/"binance-global-proxy-samples.jsonl.gz","rt") as stream:
        samples = [json.loads(line) for line in stream]
    if not samples:
        raise ValueError("No closed feature windows with known outcomes")
    times = [s[0] for s in samples]
    first = ((times[0]+TRAIN_SECONDS+86399)//86400)*86400
    last = (times[-1]//86400+1)*86400
    count = 0
    above = []
    peak = None
    for cutoff in range(first,last,86400):
        i = bisect_left(times,cutoff-TRAIN_SECONDS)
        j = bisect_left(times,cutoff)
        k = bisect_left(times,cutoff+86400)
        model = fit(samples[i:j],cutoff)
        if model is None or j==k:
            continue
        forecasts = model.predict([s[2] for s in samples[j:k]])
        count += len(forecasts)
        maximum = float(max(forecasts))
        peak = maximum if peak is None else max(peak,maximum)
        above.extend(dict(t=s[0],forecast=float(y),next_proxy_return=s[3])
                     for y,s in zip(forecasts,samples[j:k]) if y>.003)
    result = dict(
        venue="binance_global_spot",test="daily_walk_forward_forecasts_only",
        training_target="1s last trade proxy",
        start_utc=datetime.fromtimestamp(first,timezone.utc).isoformat(),
        end_exclusive_utc=datetime.fromtimestamp(last,timezone.utc).isoformat(),
        forecasts=count,forecast_above_0_30_percent=len(above),peak_forecast=peak,
        threshold=.003,above_threshold=above)
    save_manifest(root/"annual-ridge-proxy-screen.json",result)
    return {k:v for k,v in result.items() if k!="above_threshold"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start",type=date.fromisoformat)
    parser.add_argument("--end",type=date.fromisoformat)
    parser.add_argument("--screen-only",action="store_true")
    parser.add_argument("--root",type=Path,default=Path("data/history"))
    args = parser.parse_args()
    if args.screen_only:
        print(json.dumps(screen_proxy(args.root),indent=2))
        return
    if not args.start or not args.end or args.end<=args.start:
        parser.error("provide --start and a later --end, or use --screen-only")
    print(json.dumps(build_proxy(args.root,args.start,args.end),indent=2))


if __name__ == "__main__":
    main()
