"""Short diagnostic stages. Run with the continuous simulator stopped."""
import json, subprocess, time
from pathlib import Path
from urllib.request import urlopen

def compose(*args):
    subprocess.run(["docker","compose",*args],check=True)

def metrics():
    with urlopen("http://127.0.0.1:8000/metrics",timeout=30) as response:
        return json.load(response)

out=Path("reports/proof/benchmark")
out.mkdir(exist_ok=True,parents=True)
for rate in (10,100,500,1000,2500,5000):
    run=f"stage-{rate}-{time.time_ns()}"
    before=metrics()
    start=time.monotonic()
    compose("run","--rm","--no-deps","-T","simulator","python","-m","simulator.produce",
            "--rate",str(rate),"--count",str(rate*(15 if rate==10 else 3)),"--run-id",run)
    stats=subprocess.check_output(["docker","compose","stats","--no-stream","--format","json"],text=True)
    compose("exec","-T","api","python","-m","scripts.reconcile",run,"--timeout","300")
    after=metrics()
    elapsed=time.monotonic()-start
    result=json.loads((Path("data/runs")/run/"reconciliation.json").read_text())
    result.update(elapsed_s=elapsed,stream_eps=(sum(after["processing"].values())-sum(before["processing"].values()))/elapsed,
                  scoring_eps=(after["total"]-before["total"])/elapsed,stats=stats)
    (out/(run+".json")).write_text(json.dumps(result,indent=2))
