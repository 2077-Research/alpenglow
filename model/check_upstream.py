# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
import hashlib,subprocess,sys,json
from inputs import INDEX,load_inputs,ROOT
checks=ROOT/"checks/upstream.json"
actual={}
for key in INDEX:
    name,seed=key.split("-")
    path,n,_,_=load_inputs(name,int(seed))
    for offset in (0,4,12):
        cmd=[ROOT.parent/"target/release/simulations","--fixture",path,"--offset",str(offset)]
        trace=subprocess.check_output(cmd)
        if len(trace.splitlines())!=1+n*7: raise ValueError("incomplete latency matrix")
        actual[f"{key}-{offset}"]=hashlib.sha256(trace).hexdigest()

if actual!=json.loads(checks.read_text()): raise ValueError("mismatch with pinned upstream timings")
print(len(actual),"one-slot trials,",sum(v["n"] for v in INDEX.values())*7*3,"timestamps")
