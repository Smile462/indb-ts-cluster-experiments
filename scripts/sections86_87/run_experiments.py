"""Plan, check, run, resume, and audit the additional IoTDB experiments."""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from itertools import groupby
import json
import os
from pathlib import Path
import platform
import re
import shutil
import statistics
import sys
import tempfile
import uuid

from experiment_plan import make_plan, QUALITY_METHODS, THRESHOLDS, REPEATS, QUERY_TIMEOUT
from iotdb_measurements import IoTDB, disk_sample, prepared_overlap, query_sample, timestamp, command
from runtime import (PROGRAMS, RESULTS, RESULTS_ROOT, allocated_rounds, archive_layout, result_reference,
                     round_phase, section_phase, fingerprint, read, sha, table, write)
from run import metric
from metadata_timing import REQUIRED

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parent
ROOT = SCRIPTS.parent
STATE = SCRIPTS / ".state"
PROJECT_RESULTS = ROOT / "runs"
DEFAULT_RESULTS = PROJECT_RESULTS / "sections86_87"
SECTIONS = ("8.6", "8.7")
RUN_NAME = re.compile(r"run_[0-9]{3,}")
METRICS = {"disk": "disk_allocated_bytes", "memory": "rss_peak_bytes", "ri": "rand_index"}


def create_plan(sections, part, pilot=False):
    plan = {"sections": sections, "part": part, "pilot": pilot, "states": {}, "tasks": []}
    for section in sections:
        chosen = make_plan(ROOT, section, part if section == "8.6" else "all", pilot)
        plan["protocol"] = chosen["protocol"]
        plan["states"].update(chosen["states"])
        plan["tasks"].extend({**task, "section": section,
                              "point": task["id"][:-(len(task["method"]) + 1)]}
                             for task in chosen["tasks"])
    return plan


def plan_counts(plan):
    groups = dict(Counter(t["part"] for t in plan["tasks"]))
    total = sum(groups.values())
    return {"groups": groups, "max_warmups": total, "max_formal": total * REPEATS,
            "query_timeout_seconds": QUERY_TIMEOUT, "prepared_states": len(plan["states"])}


def verify_input_packages(plan):
    hashes = {}
    for section in plan["sections"]:
        directory = ROOT / "data" / section
        manifest = directory / "manifest.json"
        if not manifest.is_file():
            raise ValueError(f"Missing {manifest}; run scripts/sections86_87/prepare_data.py first")
        package = read(manifest)
        if package["schema"] != "sections86-87-input-v1" or package["section"] != section:
            raise ValueError(f"Unexpected input manifest: {manifest}")
        hashes[manifest.relative_to(ROOT).as_posix()] = sha(manifest)
        for relative, entry in package["files"].items():
            path = directory / relative
            if directory.resolve() not in path.resolve().parents:
                raise ValueError(f"Input manifest contains an external path: {relative}")
            digest = sha(path)
            if (path.stat().st_size, digest) != (entry["bytes"], entry["sha256"]):
                raise ValueError(f"Prepared input differs from its manifest: {path}")
            hashes[path.relative_to(ROOT).as_posix()] = digest

    needed = set()
    for state in plan["states"].values():
        needed.update(state["files"])
        if state["overlap"]:
            needed.update(state[key] for key in ("labels", "samples", "layout"))
            chunks, _, _ = prepared_overlap(ROOT, state, Path("tsfiles"))
            needed.update(Path(p).relative_to(ROOT).as_posix() for chunk in chunks for p in chunk["pages"])
            directory = Path(state["layout"]).parent
            for window in {t["window"] for t in plan["tasks"] if t["state"] == state["id"]}:
                for name in ("samples.tsv", "labels.csv"):
                    needed.add((directory / "windows" / f"window_{window}" / name).as_posix())
    if needed - hashes.keys():
        raise ValueError(f"Missing from prepared input manifests: {sorted(needed - hashes.keys())[:5]}")
    return hashes


def identity(plan, engine, tool_log):
    input_hashes = verify_input_packages(plan)
    assets = [
        engine.java, engine.javac, engine.agent, *sorted(engine.dist.glob("lib/*.jar")),
        engine.legacy_classes / "ExperimentClient.class",
        *sorted(engine.udf.glob("*.jar")), *sorted(p for p in (engine.dist / "conf").rglob("*") if p.is_file()),
        *(ROOT / "scripts" / f for f in ("run.py", "runtime.py", "overlap83_unique.py", "section83_layout.py")),
        *(HERE / f for f in ("run_experiments.py", "experiment_plan.py",
                             "iotdb_measurements.py", "metadata_timing.py", "SectionClient.java")),
    ]
    if not list(engine.dist.glob("lib/iotdb-server-*.jar")) or not list(engine.udf.glob("*.jar")):
        raise ValueError("Missing IoTDB server or clustering UDF JARs")
    if not engine.javac.is_file():
        raise ValueError("No javac found. Use --javac /path/to/jdk/bin/javac with a JDK 11 or later.")
    command([engine.java, "-version"], tool_log, 20)
    engine.compile(tool_log / "compile")
    version = (tool_log / "stderr.log").read_text(encoding="utf-8", errors="replace")
    return {
        "plan_sha256": fingerprint(plan),
        "input_sha256": input_hashes,
        "asset_sha256": {str(f): sha(f) for f in assets},
        "java_version": version, "machine": platform.node(), "system": platform.platform(),
        "java_home": str(engine.java_home), "javac": str(engine.javac.resolve()),
        "heap_gb": engine.cfg["iotdb_heap_gb"], "jvm_processors": 1,
    }


def allocate(base):
    used = {int(name[4:]) for name in allocated_rounds(base)}
    name = f"run_{max(used, default=0) + 1:03d}"
    for phase in ("warmup", "formal"):
        round_phase(base, phase, name).mkdir(parents=True, exist_ok=False)
    return name


@contextmanager
def runner_lock(path):
    import psutil
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        recorded = read(path)
        try:
            active = abs(psutil.Process(recorded["pid"]).create_time() - recorded["create_time"]) < .01
        except psutil.NoSuchProcess:
            active = False
        if active:
            raise RuntimeError(f"Another experiment runner is active: PID {recorded['pid']}")
        if read(path) == recorded:
            path.unlink()
    owner = {"pid": os.getpid(), "create_time": psutil.Process().create_time()}
    with path.open("x", encoding="utf-8") as handle:
        json.dump(owner, handle)
    try:
        yield
    finally:
        if path.is_file() and read(path) == owner:
            path.unlink()


def task_key(task):
    return task["section"], task["point"], task["part"]


class Results:
    def __init__(self, base, name, plan):
        self.base = base
        self.archive_root = archive_layout(base)[0]
        self.name = name
        self.plan = plan
        self.formal = round_phase(base, "formal", name)
        self.operations = self.formal / "operations"

    def path(self, phase, task, repeat=None):
        parent = section_phase(self.base, phase, self.name, task["section"]) / task["point"] / task["method"]
        return (parent / f"repeat_{repeat:03d}" if repeat else parent) / "accepted.json"

    def load(self, phase, task, repeat=None):
        path = self.path(phase, task, repeat)
        if not path.exists():
            return None
        result = read(path)
        expected = (self.name, task["section"], task["id"], task["state"], phase, repeat)
        actual = tuple(result[field] for field in ("round", "section", "id", "state", "phase", "repeat"))
        if expected != actual or any(result[k] != value for k, value in task.items()):
            raise ValueError(f"Record does not match task: {path}")
        for relative, digest in result.get("artifact_sha256", {}).items():
            if sha(result_reference(self.base, relative)) != digest:
                raise ValueError(f"Artifact changed: {relative}")
        return result

    def save(self, phase, task, result, repeat=None):
        path = self.path(phase, task, repeat)
        record = {**task, **result, "round": self.name, "phase": phase, "repeat": repeat,
                  "query_timeout_seconds": QUERY_TIMEOUT, "recorded_at": timestamp()}
        write(path, record)

    def measure(self, phase, task, snapshot, collect, repeat=None):
        path = self.path(phase, task, repeat)
        folder = path.parent / f"attempt-{uuid.uuid4().hex[:12]}"
        folder.mkdir(parents=True)
        try:
            result = collect(folder)
        except BaseException as error:
            write(folder / "failure.json", {"error": str(error), "type": type(error).__name__,
                                            "recorded_at": timestamp()})
            raise
        files = ("request.json", "query.sql", "result.json", "centers.tsv", "labels.csv",
                 "rss-start.json", "rss-end.json", "footprint.json")
        hashes = {p.relative_to(self.archive_root).as_posix(): sha(p) for p in map(folder.joinpath, files) if p.is_file()}
        result.update(artifacts=folder.relative_to(self.archive_root).as_posix(),
                      artifact_sha256=hashes, layout_sha256=snapshot["layout_sha256"])
        if task["part"] == "ri" and result["status"] == "success":
            truth = snapshot["log"] / "evaluation" / f"window_{task['window']}" / "labels.csv"
            result["truth"] = truth.relative_to(self.archive_root).as_posix()
            hashes[result["truth"]] = sha(truth)
        self.save(phase, task, result, repeat)
        return result

    def repeats(self, task):
        return [self.load("formal", task, i) for i in range(1, REPEATS + 1)]

    def finish_group(self, task, warmup, repeats):
        warmup_timeout = warmup is not None and warmup["status"] == "timeout"
        timeout = next((r for r in repeats if r is not None and r["status"] == "timeout"), None)
        if warmup is None:
            raise ValueError(f"Missing warmup for {task['id']}")
        if warmup_timeout or timeout:
            if warmup_timeout:
                skip = "skipped_warmup_timeout"
                reason = warmup["reason"]
            else:
                skip = "skipped_after_timeout"
                reason = timeout["reason"]
            for i, result in enumerate(repeats, 1):
                if result is None:
                    self.save("formal", task, {"status": skip, "reason": reason}, i)
            self.save("formal", task, {
                "status": "timeout", "primary_metric": METRICS[task["part"]],
                "primary_value": None, "formal_repeats_completed":
                    sum(r is not None and r["status"] == "success" for r in repeats),
                "formal_repeats_expected": REPEATS, "timeout_phase": "warmup" if warmup_timeout else "formal",
                "reason": reason,
                **{f"formal_{i}_status": r["status"] if r else skip
                   for i, r in enumerate(repeats, 1)},
            })
            return
        if any(r is None or r["status"] != "success" for r in repeats):
            raise ValueError(f"Group is incomplete: {task['id']}")
        self.save("formal", task, aggregate(task, repeats))

    def group(self, task, snapshot, collect):
        warmup = self.load("warmup", task)
        repeats = self.repeats(task)
        if (warmup and warmup["status"] == "timeout") or any(r and r["status"] == "timeout" for r in repeats):
            self.finish_group(task, warmup, repeats)
            return
        if all(r is not None and r["status"] == "success" for r in repeats):
            self.finish_group(task, warmup, repeats)
            return
        prior = [r for r in repeats if r is not None]
        if any(r.get("layout_sha256") != snapshot["layout_sha256"] for r in prior):
            raise ValueError(f"Rebuilt snapshot differs on resume: {task['id']}")
        # As in the earlier runner, an interrupted group warms up once in its
        # new client before the missing formal repeats. Earlier attempts remain.
        warmup = self.measure("warmup", task, snapshot, collect)
        if warmup["status"] == "success":
            for index, saved in enumerate(repeats, 1):
                if saved is None:
                    result = self.measure("formal", task, snapshot, collect, index)
                    repeats[index - 1] = result
                    if result["status"] == "timeout":
                        break
        self.finish_group(task, warmup, repeats)


def aggregate(task, repeats):
    key = METRICS[task["part"]]
    values = [r[key] for r in repeats]
    result = {"status": "success", "primary_metric": key,
              "formal_repeats_completed": REPEATS, "formal_repeats_expected": REPEATS}
    if task["part"] == "memory":
        lo, _, hi = statistics.quantiles(values, n=4, method="inclusive")
        result.update(primary_value=statistics.median(values), rss_peak_bytes=statistics.median(values),
                      rss_q1_bytes=lo, rss_q3_bytes=hi,
                      rss_start_bytes=statistics.median(r["rss_start_bytes"] for r in repeats),
                      rss_increase_bytes=statistics.median(r["rss_increase_bytes"] for r in repeats))
    elif task["part"] == "ri":
        result.update(primary_value=statistics.mean(values), rand_index=statistics.mean(values),
                      ri_sd=statistics.stdev(values))
        # Keep earlier archives readable. New live samples require every timer.
        if any("metadata_processing_seconds" in r for r in repeats):
            for field in REQUIRED:
                result[field] = statistics.mean(r[field] for r in repeats)
    else:
        if len(set(values)) != 1 or len({r["disk_logical_bytes"] for r in repeats}) != 1:
            raise ValueError("Frozen disk footprint changed between repeats")
        result.update(primary_value=values[0], disk_allocated_bytes=values[0],
                      disk_logical_bytes=repeats[0]["disk_logical_bytes"])
    if task["part"] != "disk":
        result["engine_query_seconds"] = statistics.mean(r["engine_query_seconds"] for r in repeats)
    for i, record in enumerate(repeats, 1):
        result[f"formal_{i}_value"] = record[key]
        result[f"formal_{i}_status"] = record["status"]
    return result


class Runner:
    def __init__(self, engine, results, work):
        self.engine = engine
        self.results = results
        self.plan = results.plan
        self.work = work
        self.active = ExitStack()
        self.server = None
        self.server_state = None
        self.snapshots = {}

    def stop_server(self):
        self.active.close()
        self.server = self.server_state = None

    def qualify(self, state, snapshot, tasks):
        attempt = snapshot["log"] / "path-check"
        windows = {task["window"]: task for task in tasks}
        with tempfile.TemporaryDirectory(prefix="qualification-", dir=self.work) as folder:
            home = Path(folder) / "home"
            shutil.copytree(snapshot["path"], home)
            with self.engine.server(state, home, attempt / "database") as server:
                with self.engine.worker(server[2], attempt / "client") as worker:
                    for window, template in sorted(windows.items()):
                        for method in QUALITY_METHODS:
                            observed = []
                            for theta in ("0.2", "0.8", "1.0"):
                                out = attempt / f"window_{window}" / method / theta
                                out.mkdir(parents=True)
                                result = query_sample(worker, server, {**template, "method": method, "theta": theta},
                                                      snapshot, out)
                                write(out / "accepted.json", result)
                                if result["status"] != "success":
                                    raise TimeoutError(f"Path check failed: {state['dataset']} window {window} {method}")
                                observed.append(result["overlap"])
                            if method.startswith("Page"):
                                changed = (observed[0]["selected_pages"] > observed[1]["selected_pages"]
                                           and observed[0]["corrected_pages"] < observed[1]["corrected_pages"])
                            else:
                                changed = observed[0]["selected_chunks"] > observed[1]["selected_chunks"]
                            if not changed:
                                raise ValueError(f"Threshold did not change the expected path: {out}")

    def prepare(self, id):
        if id in self.snapshots:
            return self.snapshots[id]
        self.stop_server()
        state = self.plan["states"][id]
        tasks = [task for task in self.plan["tasks"] if task["state"] == id]
        attempt = uuid.uuid4().hex[:12]
        log = self.results.operations / "imports" / id / attempt
        path = self.work / id
        path.mkdir()
        print(f"[import] {id} | {state['points']:,} points", flush=True)
        snapshot = self.engine.prepare(state, path / "home", log, tasks)
        if state["overlap"]:
            self.qualify(state, snapshot, tasks)
        self.snapshots[id] = snapshot
        return snapshot

    def queries(self, task, state, snapshot):
        attempt = self.results.operations / "clients" / task["id"] / uuid.uuid4().hex[:12]
        if task["part"] == "memory":
            self.stop_server()
            with tempfile.TemporaryDirectory(prefix="measurement-", dir=self.work) as folder:
                home = Path(folder) / "home"
                shutil.copytree(snapshot["path"], home)
                with self.engine.server(state, home, attempt / "database") as server:
                    with self.engine.worker(server[2], attempt / "client") as worker:
                        self.results.group(task, snapshot, lambda out: query_sample(worker, server, task, snapshot, out))
            return
        if self.server_state != state["id"]:
            self.stop_server()
            self.server = self.active.enter_context(
                self.engine.server(state, snapshot["path"], attempt / "database"))
            self.server_state = state["id"]
        with self.engine.worker(self.server[2], attempt / "client") as worker:
            self.results.group(task, snapshot, lambda out: query_sample(worker, self.server, task, snapshot, out))

    def reclaim(self, state):
        if self.server_state == state:
            self.stop_server()
        snapshot = self.snapshots.pop(state)
        directory = snapshot["path"].parent.resolve()
        if directory != self.work.resolve() / state:
            raise ValueError("Unexpected scratch snapshot path")
        shutil.rmtree(directory)

    def run(self):
        pending = [task for task in self.plan["tasks"] if not self.results.load("formal", task)]
        remaining = Counter(task["state"] for task in pending)
        done = len(self.plan["tasks"]) - len(pending)
        total = len(self.plan["tasks"])
        try:
            for _, siblings in groupby(pending, task_key):
                group = list(siblings)
                methods = [t for t in self.plan["tasks"] if task_key(t) == task_key(group[0])]
                if group[0]["part"] != "disk":
                    shift = (int(self.results.name[4:]) - 1) % len(methods)
                    order = [t["id"] for t in methods[shift:] + methods[:shift]]
                    group.sort(key=lambda t: order.index(t["id"]))
                for task in group:
                    id = task["state"]
                    snapshot = self.prepare(id)
                    print(f"[{done + 1}/{total}] §{task['section']} {task['id']}", flush=True)
                    if task["part"] == "disk":
                        self.results.group(task, snapshot, lambda out: disk_sample(snapshot, out))
                    else:
                        self.queries(task, self.plan["states"][id], snapshot)
                    result = self.results.load("formal", task)
                    if result["status"] == "timeout":
                        self.stop_server()
                    print(f"  {result['status']}: {result.get('primary_value')}", flush=True)
                    done += 1
                    remaining[id] -= 1
                    if not remaining[id]:
                        self.reclaim(id)
        finally:
            self.stop_server()


def audit(results):
    counts = Counter()
    for section in results.plan["sections"]:
        warmup_rows, group_rows = [], []
        for task in results.plan["tasks"]:
            if task["section"] != section:
                continue
            warmup = results.load("warmup", task)
            result = results.load("formal", task)
            repeats = results.repeats(task)
            if warmup:
                warmup_rows.append(warmup)
            if result is None:
                counts["pending"] += 1
                continue
            if warmup is None or any(r is None for r in repeats):
                raise ValueError(f"Completed group has missing records: {task['id']}")
            if result["status"] == "success":
                if warmup["status"] != "success":
                    raise ValueError(f"Successful group is missing a successful warmup: {task['id']}")
                if any(r["status"] != "success" for r in repeats):
                    raise ValueError(f"Unsuccessful repeat in success group: {task['id']}")
                if any(result[k] != value for k, value in aggregate(task, repeats).items()):
                    raise ValueError(f"Summary differs from formal repeats: {task['id']}")
                if task["part"] == "ri":
                    for record in repeats:
                        labels = result_reference(results.base, record["artifacts"]) / "labels.csv"
                        if metric(labels, result_reference(results.base, record["truth"])) != record["rand_index"]:
                            raise ValueError(f"RI does not reproduce: {labels}")
            elif result["status"] == "timeout":
                if warmup["status"] != "timeout" and not any(r["status"] == "timeout" for r in repeats):
                    raise ValueError(f"Timeout summary has no timeout record: {task['id']}")
            else:
                raise ValueError(f"Invalid group status: {task['id']}")
            group_rows.append(result)
            counts[result["status"]] += 1
        if warmup_rows:
            table(section_phase(results.base, "warmup", results.name, section) / "results.csv", warmup_rows)
        if group_rows:
            table(section_phase(results.base, "formal", results.name, section) / "results.csv", group_rows)
    summary = {"round": results.name, "counts": dict(counts), "complete": not counts["pending"],
               "planned": len(results.plan["tasks"]), "checked_at": timestamp()}
    write(results.formal / "audit.json", summary)
    print(json.dumps(summary, ensure_ascii=False), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "check", "run", "audit", "pilot"), nargs="?", default="run")
    parser.add_argument("--sections", choices=SECTIONS, nargs="+")
    parser.add_argument("--part", choices=("all", "disk", "memory"),
                        help="Select just the disk or memory portion of 8.6")
    parser.add_argument("--resume", help="Round name, e.g. run_001")
    parser.add_argument("--results-root", type=Path, help="Directory for the separate results hierarchy")
    parser.add_argument("--java-home", type=Path)
    parser.add_argument("--javac", type=Path, help="Use this compiler with the original IoTDB Java runtime")
    parser.add_argument("--details", action="store_true", help="Print the full matrix in plan mode")
    args = parser.parse_args()
    if args.resume and not RUN_NAME.fullmatch(args.resume):
        parser.error("Invalid round name")
    if args.action == "audit" and not args.resume:
        parser.error("audit requires --resume")
    if args.resume and args.action in ("plan", "check", "pilot"):
        parser.error("--resume is for run or audit")
    if args.action == "pilot" and not args.sections:
        parser.error("Select a section for pilot")
    default_base = STATE / "sections86_87/pilot-results" if args.action == "pilot" else DEFAULT_RESULTS
    base = (args.results_root or default_base).resolve()
    project_formal = base in (DEFAULT_RESULTS.resolve(), PROJECT_RESULTS.resolve())
    archives = ((RESULTS_ROOT / "server").resolve(), (ROOT / "server-results").resolve())
    if any(base == archive or archive in base.parents for archive in archives) or (
            args.action == "pilot" and project_formal):
        parser.error("Use the active results directory for formal runs and a separate directory for pilots")
    saved = read(round_phase(base, "formal", args.resume) / "run.json") if args.resume else None
    if saved and saved.get("schema") != "sections86-87-v1":
        parser.error("This round belongs to a different experiment runner")
    sections = [s for s in SECTIONS if s in args.sections] if args.sections else (saved["sections"] if saved else list(SECTIONS))
    part = args.part or (saved["part"] if saved else "all")
    if part != "all" and sections != ["8.6"]:
        parser.error("--part disk/memory requires --sections 8.6")
    if saved and (sections, part) != (saved["sections"], saved["part"]):
        parser.error("The selected sections/part differ from the recorded run")
    lock = STATE / "runner.lock" if project_formal else base / "runner.lock"
    if args.action == "audit":
        with runner_lock(lock):
            plan = read(round_phase(base, "formal", args.resume) / "tasks.json")
            if fingerprint(plan) != saved["plan_sha256"]:
                raise ValueError("The archived task list differs from the recorded plan")
            audit(Results(base, args.resume, plan))
        return
    plan = create_plan(sections, part, args.action == "pilot" or bool(saved and saved["pilot"]))
    if args.action == "plan":
        print(json.dumps(plan if args.details else plan_counts(plan), ensure_ascii=False, indent=2))
        return
    if "8.6" in sections and sys.platform != "linux" and args.action != "check":
        if not (plan["pilot"] and part == "disk"):
            parser.error("8.6 formal disk block allocation and process RSS require Linux")
    cfg = read(ROOT / "scripts/config.json")
    java_home = (args.java_home or (Path(saved["java_home"]) if saved else PROGRAMS / "iotdb/java")).resolve()
    javac = args.javac.resolve() if args.javac else (Path(saved["javac"]) if saved else None)
    if args.action == "check":
        with tempfile.TemporaryDirectory(prefix="sections86-87-check-") as folder:
            tmp = Path(folder)
            engine = IoTDB(ROOT, java_home, tmp / "classes", cfg, javac)
            receipt = identity(plan, engine, tmp / "check")
            print(json.dumps({**plan_counts(plan), "java_version": receipt["java_version"].splitlines()[0],
                              "inputs_checked": len(receipt["input_sha256"]),
                              "runtime_files_checked": len(receipt["asset_sha256"])}, ensure_ascii=False, indent=2))
        return

    with runner_lock(lock):
        name = args.resume or allocate(base)
        result = Results(base, name, plan)
        scratch = STATE / "sections86_87" if project_formal else result.formal
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=f"{name}-work-", dir=scratch) as folder:
            work = Path(folder)
            engine = IoTDB(ROOT, java_home, work / "classes", cfg, javac)
            receipt = identity(plan, engine, result.operations / "checks" / uuid.uuid4().hex[:12])
            signature = fingerprint(receipt)
            if saved and signature != saved["signature"]:
                raise ValueError("Experiment task matrix, code, data, or runtime changed. Start a new run.")
            if saved is None:
                metadata = {**receipt, "schema": "sections86-87-v1", "sections": sections, "part": part,
                            "pilot": plan["pilot"], "signature": signature, "created_at": timestamp(),
                            "round": name}
                for phase in ("warmup", "formal"):
                    folder = round_phase(base, phase, name)
                    write(folder / "tasks.json", plan)
                    write(folder / "run.json", metadata)
            print(f"[{name}] {result.formal}", flush=True)
            Runner(engine, result, work).run()
            audit(result)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    try:
        main()
    except KeyboardInterrupt:
        print("Stopped. Completed groups and formal repeats are saved; use --resume to continue.", flush=True)
        sys.exit(130)
