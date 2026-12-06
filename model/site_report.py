# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Archive the shared-uplink control, keeping its three modes and all raw observations."""
import csv
import gzip
import hashlib
import io
import json
import zipfile
from collections import defaultdict
from itertools import product

from inputs import cache
from streaming import MAPS,MODES,OUTPUT,PAIRED,TICK
from stream_report import key, member, write_csv

def read(z,folder,file):
    return list(csv.DictReader(io.StringIO(gzip.decompress(z.read(folder+"/"+file+".csv.gz")).decode())))

def cases():
    return [(m,p,25,s,"stream",512) for m,p,s in product(MAPS,(20.,.5),PAIRED)]

def report():
    with zipfile.ZipFile(OUTPUT/"site-trials.zip") as site, zipfile.ZipFile(OUTPUT/"trials.zip") as original:
        result=[]
        for m,p in product(MAPS,(20.,.5)):
            for label,z in (("independent",original),("10 Gbit/s",site)):
                windows=defaultdict(list); times=defaultdict(list)
                for seed in PAIRED:
                    folder=key((m,p,25,seed,"stream",512))
                    clients=read(z,folder,"clients"); blocks=read(z,folder,"blocks")
                    assert [r for r in clients if r["mode"]=="stock"]==[r for r in read(original,folder,"clients") if r["mode"]=="stock"]
                    bymode={mode:[r for r in blocks if r["mode"]==mode] for mode in MODES}
                    for w in json.loads(z.read(folder+"/windows.json")):
                        mode=w["mode"]; b=bymode[mode]
                        lo=int(b[len(b)//4]["seal_ns"]);hi=int(b[3*len(b)//4]["seal_ns"])
                        assert w["window_ns"]==hi-lo and w["finalized"]==sum(lo<int(r["hard_ns"])<=hi for r in b)
                        windows[mode].append(w)
                    for r in clients: times[r["mode"]].append((int(r["hard_ns"])-int(r["submit_ns"]))/1e6)
                for mode in MODES:
                    w=windows[mode]; t=sorted(times[mode])
                    result.append(dict(map=m,slot_ms=p,site=label,mode=mode,samples=len(t),
                                       production_s=round(sum(r["produced"] for r in w)*1e9/sum(r["window_ns"] for r in w),4),
                                       min_backlog_delta=min(r["backlog_end"]-r["backlog_start"] for r in w),
                                       max_backlog_delta=max(r["backlog_end"]-r["backlog_start"] for r in w),
                                       hard_p50_ms=round(t[(len(t)-1)//2],4),
                                       blocks_s=round(sum(r["finalized"] for r in w)*1e9/sum(r["window_ns"] for r in w),4)))
        write_csv("site.csv",result)

if __name__=="__main__":
    import sys
    if sys.argv[1:] == ["pack"]:
        base=cache().parent/"site-10000000000"/f"runs-{TICK}"
        dest=OUTPUT/"site-trials.zip"
        with zipfile.ZipFile(dest.with_suffix(".tmp"),"w") as z:
            for case in cases():
                folder=key(case)
                for file in ("blocks.csv.gz","clients.csv.gz","windows.json"):
                    member(z,folder+"/"+file,(base/folder/file).read_bytes())
        dest.with_suffix(".tmp").replace(dest)
    report()
    if sys.argv[1:] == ["pack"]:
        files=sorted(p for p in OUTPUT.iterdir() if p.suffix in (".zip",".csv",".json",".txt"))
        (OUTPUT/"checksums.sha256").write_text("".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in files))
