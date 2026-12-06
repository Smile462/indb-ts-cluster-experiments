"""Plot individual successful formal observations from one user-selected run."""
import argparse
import collections
import json
import math
import re
from pathlib import Path

METRICS = {"engine_query_seconds": ("Engine query time (s)",1),
           "rand_index": ("Rand index",1),
           "disk_allocated_bytes": ("Allocated disk (MiB)",2**20),
           "rss_peak_bytes": ("Peak server RSS (MiB)",2**20),
           "rss_increase_bytes": ("Increase in server RSS (MiB)",2**20)}

def dimensions(r):
    if r["section"] in ("8.6","8.7"):
        axis=r.get("axis","threshold")
        return r["part"]+"-"+axis, axis, float(r["theta"] if axis=="threshold" else r["x"])
    kind=r["experiment"]
    if kind=="ucr_quality":
        return kind, "dataset", r["dataset"]
    name={"sequence_number":"n","sequence_length":"l","complementary_ratio":"ratio","overlap_ratio":"ratio","overlap_length":"overlap"}[kind]
    value=re.search(r"(?:^|;)\s*"+name+r"=(-?[\d.]+)",r["condition"])
    return kind,name,float(value.group(1))

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run",type=Path,help="Directory containing ONE round of repeat records")
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    panels=collections.defaultdict(lambda:collections.defaultdict(list))
    status=collections.Counter()
    rounds=set()
    for f in sorted(args.run.rglob("repeat_*/accepted.json")):
        r=json.loads(f.read_text(encoding="utf-8-sig"))
        if r.get("phase")!="formal" or not r.get("repeat"):
            continue
        run_dir=next((p for p in f.parents if p.name==r.get("round")),None)
        if run_dir is None:raise ValueError(f"Unrecognized run directory for {f}")
        rounds.add(run_dir)
        status[r["status"]]+=1
        if r["status"]!="success":continue
        kind,axis,x=dimensions(r)
        dataset=r["dataset"] if axis!="dataset" else "ucr"
        for key in METRICS:
            v=r.get(key)
            if isinstance(v,(float,int)) and math.isfinite(v):
                panel=(r["section"],r.get("platform","iotdb"),dataset,kind,axis,key)
                panels[panel][r["method"]].append((x,v/METRICS[key][1]))
    if not panels:parser.error(f"No successful formal repeat records in {args.run}. Status counts: {dict(status)}")
    if len(rounds)>1:parser.error("Select a single round directory")
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    args.output.mkdir(parents=True,exist_ok=True)
    for (section,engine,dataset,kind,axis,key),methods in sorted(panels.items()):
        fig,ax=plt.subplots(figsize=(9,4.8),layout="constrained")
        for method,points in sorted(methods.items()):
            xs,ys=zip(*sorted(points))
            ax.scatter(xs,ys,s=16,alpha=.65,label=method)
        ax.set(xlabel=axis,ylabel=METRICS[key][0],title=f"{section} / {engine} / {dataset} / {kind}")
        if axis=="dataset":ax.tick_params(axis="x",labelrotation=70)
        ax.legend(fontsize="small",ncols=2)
        fig.savefig(args.output/f"{section}_{engine}_{dataset}_{kind}_{key}.png",dpi=140)
        plt.close(fig)
    print(f"{len(panels)} plots. Formal repeat status counts: {dict(status)}")

if __name__=="__main__":main()
