"""Run selected benchmark conditions for sections 8.2 through 8.5."""
import argparse
import csv
import os
import re
import sys
import uuid
from pathlib import Path

from prepare import layout
from run import Runner
from runtime import ROOT, SCRIPTS, fingerprint, read, write

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["plan", "run"])
    parser.add_argument("section", choices=["8.2", "8.3", "8.4", "8.5"])
    parser.add_argument("--dataset", action="append", help="Repeat for multiple datasets. Default: public datasets.")
    parser.add_argument("--engine", choices=["iotdb", "rocksdb", "postgresql"])
    parser.add_argument("--experiment", help="For example sequence_number, overlap_ratio or overlap_length")
    parser.add_argument("--method", action="append")
    parser.add_argument("--condition", help="Exact condition from plan, e.g. n=400")
    parser.add_argument("--limit", type=int, help="First N sorted conditions for a short run")
    args = parser.parse_args()
    cfg = read(SCRIPTS/"config.json")
    methods = cfg["quality_methods" if args.section == "8.5" else "methods"]
    if args.method and not set(args.method) <= set(methods):
        parser.error(f"Available methods: {methods}")
    with (ROOT/"protocol/workloads.csv").open() as inp:
        selection = [r for r in csv.DictReader(inp) if r["section"] == args.section and
            (r["dataset"] in args.dataset if args.dataset else r["dataset"] not in ("gw","ty")) and
            (not args.engine or args.engine == r["platform"]) and
            (not args.experiment or args.experiment == r["experiment"]) and
            (not args.condition or args.condition == r["tag"])]
    def order(row):
        kinds = ["sequence_number","sequence_length","complementary_ratio","overlap_ratio","overlap_length","ucr_quality"]
        quantities = tuple(float(x) for x in re.findall(r"=(-?\d+(?:\.\d+)?)", row["tag"]))
        return (row["platform"],row["dataset"],kinds.index(row["experiment"]),quantities)
    selection.sort(key=order)
    if args.limit is not None:
        if args.limit < 1: parser.error("--limit must be positive")
        selection = selection[:args.limit]
    if not selection:
        parser.error("No matching conditions. Use plan and omit optional filters to list the matrix.")
    if args.action=="plan":
        for r in selection:
            print(r["platform"], r["dataset"], r["experiment"], r["tag"], f"Q=[{r['a']},{r['b']}]")
        return

    plan = {"states": {}, "points":[]}
    for r in selection:
        ds, kind = r["dataset"], r["experiment"]
        width, k, total = map(int,(r["l"],r["k"],r["points"]))
        folder = ROOT/"data"/"8.2"/ds
        layout_path = labels = samples = None
        if args.section=="8.3":
            folder = layout(ds,kind,total,width,float(r["ratio"]),int(r["overlap"]))
            layout_path = str(folder/"layout.json")
            files = sorted(folder.glob("page_*.csv"))
        elif args.section=="8.5":
            folder = ROOT/"data"/"8.5"/ds
            files=[folder/"import.csv"]
            labels,samples = str(folder/"labels.csv"), str(folder/"samples.tsv")
        elif kind=="sequence_length":
            files=sorted((folder/"sequence_length"/f"l_{width}").glob("*.csv"))
        else:
            files=[folder/"sequence_number"/f"{ds}.csv"]
        if not files or any(not p.is_file() for p in files):
            raise FileNotFoundError(f"Prepare inputs for {ds} first (scripts/prepare.py)")
        state = dict(platform=r["platform"], dataset=ds,l=width,k=k,points=total,page_points=cfg["page_points"],
                     g=cfg["chunk_pages"],build_seed=cfg["seed"],layout=layout_path,input_files=list(map(str,files)))
        sid=ds+"-"+fingerprint(state)[:16]
        plan["states"][sid]={"id":sid,**state}
        point=dict(section=args.section,experiment=kind,state=sid,a=int(r["a"]),b=int(r["b"]),
                   tag=r["tag"], methods=args.method or methods,labels=labels,samples=samples)
        plan["points"].append({"id":kind+"-"+ds+"-"+fingerprint(point)[:16],**point})
    cfg["iotdb_port"]=int(os.environ.get("INDB_IOTDB_PORT",cfg["iotdb_port"]))
    cfg["postgresql_port"]=int(os.environ.get("INDB_PG_PORT",cfg["postgresql_port"]))
    cfg.update(platforms=sorted({r["platform"] for r in selection}),python=sys.executable,
               external_python=os.environ.get("TIME2FEAT_PYTHON",sys.executable),octave=os.environ.get("OCTAVE","octave-cli"))
    batch=ROOT/"runs"/("batch-"+uuid.uuid4().hex[:12])
    batch.mkdir(parents=True)
    write(batch/"plan.json",plan)
    write(batch/"configuration.json",cfg)
    print(f"Run directory: {batch}",flush=True)
    from sections86_87.run_experiments import runner_lock
    with runner_lock(SCRIPTS/".state"/"benchmark.lock"):
        Runner(cfg,plan,"run_001",1,results=batch,signature=fingerprint([cfg,plan]),operations=batch/"operations").run()

if __name__=="__main__":
    sys.path.insert(1,str(SCRIPTS/"sections86_87"))
    sys.stdout.reconfigure(encoding="utf-8")
    main()
