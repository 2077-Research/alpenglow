# Copyright (c) Anza Technology, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the stock model output against the historical C++ file digests."""
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path
from inputs import ROOT, load_inputs

def main():
    expected=json.loads((ROOT/"checks/stock.json").read_text())["rosters"]
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        times=root/"submissions"
        times.write_text("".join(f"{i*3000000}\n" for i in range(3000)))
        for roster,case in expected.items():
            name,seed=roster.split("-")
            base,n,obs,draws=load_inputs(name,int(seed))
            dest=root/roster
            command=[ROOT/"target/release/alpenglow-model","stock",n,obs,20000000,25,1,16,1,
                     base/"weights.txt",base/"matrix.bin",draws,0,times,dest,"-",int(name=="smoke")]
            subprocess.run(list(map(str,command)),check=True,env={**os.environ,"MODEL_HANDOFF":"reference"})
            actual={f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in dest.iterdir()}
            if actual!=case["sha256"]: raise ValueError(f"{roster} differs from the stock oracle")
            print(f"{roster}: {len(actual)} identical output files")

if __name__=="__main__": main()
