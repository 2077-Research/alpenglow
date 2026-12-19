# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Independently rebuild the published client quantiles and block rates from the raw archive."""
from collections import defaultdict
import csv
import gzip
import hashlib
import io
import math
from pathlib import Path
import zipfile

BASE=Path(__file__).resolve().parent/"results"
def rows(z,name):
    return csv.DictReader(io.StringIO(gzip.decompress(z.read(name)).decode()))
def key(name,slot,pct,load,height,mode):
    return name,float(slot),int(pct),load,int(height) if load=="stream" else None,mode

def verify(archive, table, checks=()):
    samples=defaultdict(lambda:([],[]))
    counts=defaultdict(lambda:[0,0,0,0])
    cases=0
    with zipfile.ZipFile(BASE/archive) as z:
        for check in checks:
            header,*files=(BASE/check).read_text().splitlines()
            folder=header.split(";")[0]
            for line in files:
                expected,name=line.split()
                assert hashlib.sha256(z.read(folder+"/"+name)).hexdigest()==expected,(check,name)
        for entry in z.namelist():
            if entry.startswith("tick-") or not entry.endswith("/blocks.csv.gz"): continue
            folder=entry.split("/")[0]
            name,slot,pct,_,load,height,_,sends,profile=folder.split("-")
            run = (sends, profile)
            blocks=defaultdict(list)
            for r in rows(z,entry):
                blocks[r["mode"],int(r["draw"])].append((int(r["seal_ns"]),int(r["hard_ns"])))
            if load=="stream":
                last=min(b[-1][0] for b in blocks.values())
                lo_common=max(last//4,max(min(t for _,t in b) for b in blocks.values()))
                hi_common=3*last//4
                for (mode,draw),b in blocks.items():
                    assert draw==0 and len(b)==int(height)
                    lo,hi=b[len(b)//4][0],b[3*len(b)//4][0]
                    a=counts[key(name,slot,pct,load,height,mode),run]
                    a[0]+=sum(lo<t<=hi for _,t in b);a[1]+=hi-lo
                    a[2]+=sum(lo_common<t<=hi_common for _,t in b);a[3]+=max(0,hi_common-lo_common)
            for r in rows(z,folder+"/clients.csv.gz"):
                mode=r["mode"];t=int(r["submit_ns"]);soft=int(r["soft_ns"]);hard=int(r["hard_ns"])
                b=blocks[mode,int(r["draw"])]; seal,proof=b[int(r["slot"])]
                assert proof==hard and t<=int(r["at_leader_ns"])<=int(r["included_ns"])<=seal<=min(soft,hard)
                if load=="stream": assert b[len(b)//4][0]<=t<b[3*len(b)//4][0]
                soft_samples,hard_samples=samples[key(name,slot,pct,load,height,mode),run]
                soft_samples.append(soft-t);hard_samples.append(hard-t)
            cases+=1
    with (BASE/table).open() as f:
        published=list(csv.DictReader(f))
    assert len(published)==len(samples)
    for row in published:
        trial = key(row["map"],row["slot_ms"],row.get("replay_pct","25"),
                    row.get("load","stream"),row.get("heights","512"),row["mode"])
        k = trial, (row.get("sends","512"),row.get("consensus","measured"))
        assert k in samples
        for label,values in zip(("soft","hard"),samples[k]):
            values.sort()
            assert int(row["samples"])==len(values)
            for suffix,p in (("50",.5),("95",.95),("99",.99),("999",.999)):
                if table == "workloads.csv" and suffix != "50": continue
                actual=values[math.ceil(len(values)*p)-1]/1e6
                assert abs(actual-float(row[f"{label}_p{suffix}_ms"]))<=.0000051
        if k in counts:
            n,ns,common,common_ns=counts[k]
            assert abs(n*1e9/ns-float(row["blocks_s"]))<=.000051
            if common_ns: assert abs(common*1e9/common_ns-float(row["common_blocks_s"]))<=.000051
            else: assert row["common_blocks_s"]==""
    print(f"{table} verified across {cases} trial groups, {len(published)} rows, {sum(len(a) for a,b in samples.values()):,} tagged observations. Quantiles and both rate windows agree.")
if __name__=="__main__":
    verify("trials.zip", "summary.csv", ("clock-check.txt", "repeat.txt"))
    verify("workloads.zip", "workloads.csv")
