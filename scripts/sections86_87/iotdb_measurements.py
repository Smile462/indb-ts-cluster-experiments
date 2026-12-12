"""IoTDB process and measurement adapters for the two additional sections."""

from array import array
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

from experiment_plan import CHUNK_PAGES, PAGE_POINTS, QUERY_TIMEOUT, SEED
from metadata_timing import native_fields

sys.path.insert(1, str(Path(__file__).resolve().parents[1]))
from overlap83_unique import construct, check_geometry
from section83_layout import assign
from runtime import PROGRAMS, properties, read, sha, write
from run import metric

STARTUP_TIMEOUT = 600
IMPORT_TIMEOUT = 86400
PAIR = struct.Struct(">qd")


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def stop(process, timeout=15):
    if process.poll() is not None:
        return
    try:
        process.terminate()
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def command(argv, folder, timeout, cwd=None):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / "stdout.log").open("wb") as out, (folder / "stderr.log").open("wb") as err:
        result = subprocess.run(list(map(str, argv)), stdout=out, stderr=err, cwd=cwd, timeout=timeout)
    if result.returncode:
        error = (folder / "stderr.log").read_text(encoding="utf-8", errors="replace")[-3000:]
        raise RuntimeError(f"Exit {result.returncode} in {folder}\n{error}")


class QueryWorker:
    def __init__(self, argv, folder):
        self.folder = folder
        self.lines = queue.Queue()
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / "stderr.log").open("wb") as err:
            self.process = subprocess.Popen(
                list(map(str, argv)), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=err, encoding="utf-8", errors="replace", text=True, bufsize=1,
            )
        self.reader = threading.Thread(target=self.read_output, daemon=True)
        self.reader.start()
        try:
            self.wait("@@READY", 120)
        except BaseException:
            self.close()
            raise

    def read_output(self):
        with (self.folder / "stdout.log").open("w", encoding="utf-8") as log:
            for line in self.process.stdout:
                log.write(line)
                log.flush()
                if line.startswith("@@"):
                    self.lines.put(line.strip())
        self.lines.put(None)

    def wait(self, marker, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                line = self.lines.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                break
            if line is None:
                error = (self.folder / "stderr.log").read_text(encoding="utf-8", errors="replace")[-3000:]
                raise RuntimeError(f"IoTDB client exited in {self.folder}\n{error}")
            if line == marker and time.monotonic() <= deadline:
                return
        raise TimeoutError(f"{marker} exceeded {timeout}s")

    def query(self, request):
        self.process.stdin.write(json.dumps(request, ensure_ascii=True) + "\n")
        self.process.stdin.flush()
        self.wait("@@DONE", QUERY_TIMEOUT)

    def close(self):
        if self.process.poll() is None:
            try:
                self.process.stdin.write("QUIT\n")
                self.process.stdin.flush()
                self.process.wait(timeout=3)
            except (OSError, subprocess.TimeoutExpired):
                stop(self.process, 3)
        self.reader.join()
        self.process.stdin.close()
        self.process.stdout.close()


def csv_values(root, state):
    expected = 0
    for file in state["files"]:
        with (root / file).open(encoding="utf-8-sig") as stream:
            for index, line in enumerate(stream):
                time_text, value_text = line.strip().split(",", 1)
                if index == 0 and time_text == "Time":
                    continue
                ts, value = int(time_text), float(value_text)
                if ts != expected or not math.isfinite(value):
                    raise ValueError(f"Invalid input timestamp/value at {file}:{index+1}")
                yield value
                expected += 1
                if expected == state["points"]:
                    return
    raise ValueError(f"{state['id']}: only {expected} source values")


def expected_page(timestamps, values):
    digest = hashlib.sha256()
    for ts in timestamps:
        digest.update(PAIR.pack(ts, values[ts]))
    return timestamps[0], timestamps[-1], len(timestamps), digest.hexdigest()


def dense_layout(root, state):
    pages = []
    digest = hashlib.sha256()
    for ts, value in enumerate(csv_values(root, state)):
        digest.update(PAIR.pack(ts, value))
        if (ts + 1) % PAGE_POINTS == 0 or ts + 1 == state["points"]:
            first = ts - ts % PAGE_POINTS
            pages.append((first, ts, ts - first + 1, digest.hexdigest()))
            digest = hashlib.sha256()
    return [tuple(pages[i:i + CHUNK_PAGES]) for i in range(0, len(pages), CHUNK_PAGES)]


def overlap_layout(root, state, folder):
    # Keep each original value indexed by its unique timestamp. The existing
    # 8.3 layout helpers form intersecting ranges and assign ordered lanes.
    values = array("d", csv_values(root, state))
    indexes, _ = construct(state["points"], 1, 5000)
    seen = bytearray(len(values))
    pages = []
    expected = {}
    for index, timestamps in enumerate(indexes):
        file = folder / "pages" / f"page-{index:04d}.csv"
        file.parent.mkdir(parents=True, exist_ok=True)
        with file.open("w", encoding="ascii", newline="\n") as out:
            out.write("Time,root.experiment.d0.s0\n")
            for ts in timestamps:
                if seen[ts]:
                    raise ValueError(f"Repeated timestamp {ts}")
                seen[ts] = 1
                out.write(f"{ts},{values[ts]!r}\n")
        page = {
            "index": index, "file": str(file), "start_time": timestamps[0],
            "end_time": timestamps[-1], "physical_rows": len(timestamps),
        }
        pages.append(page)
        expected[index] = expected_page(timestamps, values)
    if not all(seen):
        raise ValueError("Overlap input contains missing timestamps")
    groups = assign(pages, CHUNK_PAGES)
    geometry = check_geometry(pages, state["l"], state["points"], 1, 5000)
    chunks = [
        {"file": str(folder / "tsfiles" / f"{i+1}-1-0-0.tsfile"),
         "pages": [p["file"] for p in group]}
        for i, group in enumerate(groups)
    ]
    expected_chunks = [tuple(expected[p["index"]] for p in group) for group in groups]
    return chunks, expected_chunks, geometry


def prepared_overlap(root, state, build_folder):
    layout_path = root / state["layout"]
    layout = read(layout_path)
    for key in ("dataset", "points", "l", "k"):
        if layout[key] != state[key]:
            raise ValueError(f"Prepared layout differs from the experiment plan: {layout_path}")
    if (layout["page_points"], layout["g"], layout["overlap_length"]) != (PAGE_POINTS, CHUNK_PAGES, 5000):
        raise ValueError(f"Unexpected prepared layout parameters: {layout_path}")
    pages = {p["page_index"]: p for p in layout["pages"]}
    if len(pages) != len(layout["pages"]):
        raise ValueError(f"Duplicate physical Page in {layout_path}")
    used = []
    chunks, expected = [], []
    for cid, chunk in enumerate(layout["chunks"]):
        members = [pages[i] for i in chunk["page_indices"]]
        if chunk["chunk_id"] != cid or not 1 <= len(members) <= CHUNK_PAGES:
            raise ValueError(f"Invalid Chunk membership: {layout_path}")
        files = []
        for pos, page in enumerate(members):
            relative = Path(page["file"])
            if (relative.parent != Path("pages") or page["chunk_id"] != cid or page["page_in_chunk"] != pos):
                raise ValueError(f"Invalid physical Page reference: {layout_path}")
            files.append(str(layout_path.parent / relative))
            used.append(page["page_index"])
        chunks.append({"file": str(build_folder / f"{cid+1}-1-0-0.tsfile"), "pages": files})
        expected.append(tuple((p["start_time"], p["end_time"], p["physical_rows"], p["data_sha256"])
                              for p in members))
    if sorted(used) != sorted(pages):
        raise ValueError(f"Each Page must belong to exactly one Chunk: {layout_path}")
    return chunks, expected, layout["geometry"]


def prepare_slices(root, state, tasks, folder):
    labels = (root / state["labels"]).read_text(encoding="utf-8-sig").splitlines()
    samples = (root / state["samples"]).read_text(encoding="utf-8-sig").splitlines()
    if not all(labels) or len(labels) != len(samples) or len(samples) * state["l"] != state["points"]:
        raise ValueError(f"{state['dataset']}: samples/labels length mismatch")
    source = csv_values(root, state)
    for row in samples:
        cells = row.split()
        if len(cells) != state["l"] or any(float(cell) != next(source) for cell in cells):
            raise ValueError(f"{state['dataset']}: import CSV and sample matrix disagree")
    if next(source, None) is not None:
        raise ValueError("Unused input rows")
    for window, start, end in sorted({(t["window"], t["start"], t["end"]) for t in tasks}):
        dest = folder / f"window_{window}"
        dest.mkdir(parents=True, exist_ok=True)
        truth = labels[start:end]
        minimum_class_count = max(5, (end - start + 9) // 10)
        if len(truth) != end - start or sum(truth.count(label) >= minimum_class_count for label in set(truth)) < 2:
            raise ValueError(f"{state['dataset']}: window {window} lacks two labeled groups")
        (dest / "samples.tsv").write_text("\n".join(samples[start:end]) + "\n", encoding="utf-8")
        (dest / "labels.csv").write_text("\n".join(truth) + "\n", encoding="utf-8")


def validate_layout(state, layout, expected):
    result = []
    for chunk in layout["chunks"]:
        if (chunk["encoding"], chunk["compression"]) != ("PLAIN", "SNAPPY"):
            raise ValueError("Unexpected TsFile encoding/compression")
        pages = chunk["pages"]
        starts = [page["a"] for page in pages]
        multi = len(pages) > 1
        if not pages or starts != sorted(starts) or len(pages) > CHUNK_PAGES:
            raise ValueError("Unexpected Page order or count")
        cluster = state["storage"] != "S0"
        aggregate = multi and state["storage"] == "SH"
        if any(p["payload"] != cluster for p in pages):
            raise ValueError(f"{state['id']}: unexpected Page payload")
        if chunk["chunk_payload"] != aggregate or chunk["payload"] != (aggregate or (cluster and not multi)):
            raise ValueError(f"{state['id']}: unexpected Chunk payload")
        result.append(tuple((p["a"], p["b"], p["points"], p["data_sha256"]) for p in pages))
    if sorted(result) != sorted(expected):
        raise ValueError(f"{state['id']}: decoded timestamps, values or physical Page/Chunk layout differ")
    if state["overlap"]:
        chunks = sorted((c["a"], c["b"]) for c in layout["chunks"])
        if not any(a <= end for (_, end), (a, _) in zip(chunks, chunks[1:])):
            raise ValueError("No physical overlapping Chunk ranges")
        if not any("unsequence" in Path(c["file"]).parts for c in layout["chunks"]):
            raise ValueError("No physical unsequence TsFile")


def verify_windows(layout, tasks):
    def crossing(a, b, units):
        for unit in units:
            covered = max(0, min(b, unit["b"]) - max(a, unit["a"]) + 1)
            span = unit["b"] - unit["a"] + 1
            if span <= 5 * covered < span * 4:
                return True
        return False

    pages = [p for c in layout["chunks"] for p in c["pages"]]
    chunks = [c for c in layout["chunks"] if c["chunk_payload"]]
    for a, b in {(t["a"], t["b"]) for t in tasks}:
        if not crossing(a, b, pages) or not crossing(a, b, chunks):
            raise ValueError(f"Physical Page and Chunk coverage not crossed in [{a},{b}]")


class IoTDB:
    def __init__(self, root, java_home, classes, cfg, javac=None):
        self.root = root
        suffix = ".exe" if os.name == "nt" else ""
        self.java_home = java_home
        self.java = java_home / "bin" / f"java{suffix}"
        bundled_compiler = java_home / "bin" / f"javac{suffix}"
        compiler = javac or (bundled_compiler if bundled_compiler.is_file()
                             else Path(shutil.which("javac") or bundled_compiler))
        self.javac = compiler.resolve()
        self.dist = PROGRAMS / "iotdb"
        self.udf = self.dist / "ext/udf"
        self.classes = classes
        self.agent = PROGRAMS / "clients/engine-timing-agent.jar"
        self.legacy_classes = PROGRAMS / "clients/java"
        self.classpath = os.pathsep.join(map(str, (classes, self.legacy_classes,
                                                   self.dist / "lib/*", self.udf / "*")))
        self.cfg = cfg

    def compile(self, log):
        self.classes.mkdir(parents=True, exist_ok=True)
        command([self.javac, "-J-Dfile.encoding=UTF-8", "--release", "11", "-encoding", "UTF-8", "-cp", self.classpath,
                 "-d", self.classes, Path(__file__).with_name("SectionClient.java")],
                log, 120)

    def argv(self, main, *args, jvm=()):
        return [self.java, "-Dfile.encoding=UTF-8", "-Duser.language=en", "-Duser.country=US",
                f"-Dsection85.seed={SEED}", f"-Djournal.build_seed={SEED}",
                "-XX:ActiveProcessorCount=1", *jvm, "-cp", self.classpath, main, *args]

    def client(self, action, request, folder, port=0, timeout=IMPORT_TIMEOUT):
        dest = folder / "request.json"
        write(dest, request)
        command(self.argv("ExperimentClient", action, "127.0.0.1", port, dest), folder, timeout)

    @contextmanager
    def server(self, state, home, log):
        def bind_port():
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            return sock

        conf = home / "conf"
        shutil.copytree(self.dist / "conf", conf, dirs_exist_ok=True)
        with bind_port() as rpc, bind_port() as sync:
            port = rpc.getsockname()[1]
            values = {
                "rpc_address": "127.0.0.1", "rpc_port": port, "sync_server_port": sync.getsockname()[1],
                "system_dir": "runtime/system", "data_dirs": "runtime/data", "wal_dir": "runtime/wal",
                "query_dir": "runtime/query", "tracing_dir": "runtime/tracing", "udf_root_dir": self.udf,
                "cluster_num": state["k"], "seq_length": state["l"], "max_number_of_points_in_page": PAGE_POINTS,
                "page_size_in_byte": 1073741824, "group_size_in_byte": 1073741824,
                "memtable_size_threshold": 1073741824, "enable_seq_space_compaction": "false",
                "enable_unseq_space_compaction": "false", "enable_cross_space_compaction": "false",
                "enable_metric": "false", "enable_mqtt_service": "false", "enable_influxdb_rpc_service": "false",
            }
            settings = conf / "iotdb-engine.properties"
            settings.write_text(properties(settings.read_text(encoding="utf-8-sig"), values), encoding="utf-8")
        log.mkdir(parents=True, exist_ok=True)
        stdout = log / "stdout.log"
        flags = [
            "-Xms256m", f"-Xmx{self.cfg['iotdb_heap_gb']}g", "-XX:MaxDirectMemorySize=2g",
            f"-javaagent:{self.agent}", f"-Djournal.storage_state={state['storage']}",
            f"-DIOTDB_HOME={home}", f"-DTSFILE_HOME={home}", f"-DIOTDB_CONF={conf}",
            f"-DTSFILE_CONF={conf}", f"-DIOTDB_LOG_DIR={log}",
            f"-Dlogback.configurationFile={conf / 'logback.xml'}",
        ]
        argv = self.argv("org.apache.iotdb.db.service.IoTDB", jvm=flags)
        with stdout.open("wb") as out, (log / "stderr.log").open("wb") as err:
            process = subprocess.Popen(list(map(str, argv)), cwd=home, stdout=out, stderr=err)
        try:
            write(log / "owner.json", {"pid": process.pid, "argv": list(map(str, argv)), "port": port})
            until = time.monotonic() + STARTUP_TIMEOUT
            while time.monotonic() < until:
                if process.poll() is not None:
                    raise RuntimeError(f"IoTDB refused to start. See {log}")
                if b"Congratulation, IoTDB is set up successfully." in stdout.read_bytes():
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=1):
                            pass
                    except (ConnectionRefusedError, TimeoutError):
                        pass
                    else:
                        self.client("ping", {}, log / "ping", port, min(20, max(1, until - time.monotonic())))
                        break
                time.sleep(0.25)
            else:
                raise TimeoutError(f"IoTDB startup exceeded {STARTUP_TIMEOUT}s. See {log}")
            yield process, stdout, port
        finally:
            stop(process, 15)

    def prepare(self, state, snapshot, log, tasks):
        request = {
            "k": state["k"], "l": state["l"], "points": state["points"],
            "page_points": PAGE_POINTS, "g": CHUNK_PAGES,
            "input_files": [str(self.root / file) for file in state["files"]],
        }
        if state["overlap"]:
            with tempfile.TemporaryDirectory(prefix="layout-", dir=snapshot.parent) as stage:
                chunks, expected, geometry = prepared_overlap(self.root, state, Path(stage))
                write(log / "geometry.json", geometry)
                self.client("layout", {**request, "chunks": chunks}, log / "build")
                with self.server(state, snapshot, log / "database") as (_, _, port):
                    self.client("import", {**request, "load_files": [c["file"] for c in chunks]},
                                log / "import", port)
        else:
            expected = dense_layout(self.root, state)
            with self.server(state, snapshot, log / "database") as (_, _, port):
                self.client("import", request, log / "import", port)
        data = snapshot / "runtime/data"
        measure = log / "physical-layout.json"
        argv = self.argv("SectionClient", "inspect", data, measure,
                         jvm=(f"-DTSFILE_CONF={snapshot / 'conf'}",))
        command(argv, log / "inspect", IMPORT_TIMEOUT)
        layout = read(measure)
        validate_layout(state, layout, expected)
        if state["overlap"]:
            verify_windows(layout, tasks)
            window_root = (self.root / state["layout"]).parent / "windows"
            for window in sorted({task["window"] for task in tasks}):
                name = f"window_{window}"
                shutil.copytree(window_root / name, log / "evaluation" / name)
        # Independent of the timestamp used in TsFile filenames when rebuilt.
        digest = hashlib.sha256(json.dumps(sorted(expected), separators=(",", ":")).encode()).hexdigest()
        return {"path": snapshot, "layout_sha256": digest, "log": log}

    @contextmanager
    def worker(self, port, folder):
        worker = QueryWorker(self.argv("SectionClient", "serve", port), folder)
        try:
            yield worker
        finally:
            worker.close()


def proc_hwm(pid):
    proc = Path(f"/proc/{pid}/status")
    try:
        text = proc.read_text(encoding="ascii")
    except (FileNotFoundError, ProcessLookupError):
        return None
    match = re.search(r"^VmHWM:\s+(\d+)\s+kB$", text, re.M)
    return int(match.group(1)) * 1024 if match else None


def query_sample(worker, server, task, snapshot, folder):
    process, stdout, _ = server
    request = {k: task[k] for k in ("a", "b", "l", "k", "method")}
    request.update(out=str(folder), timeout=QUERY_TIMEOUT, theta_page=task["theta"],
                   theta_chunk=task["theta"] if task["method"].startswith("Chunk") else "0.8")
    if task["part"] == "memory":
        request["rss_pid"] = process.pid
    if task["part"] == "ri":
        evaluation = snapshot["log"] / "evaluation" / f"window_{task['window']}"
        request["samples"] = str(evaluation / "samples.tsv")
    write(folder / "request.json", request)
    offset = stdout.stat().st_size
    started = timestamp()
    clock = time.monotonic()
    try:
        worker.query(request)
    except TimeoutError as error:
        partial = next((read(folder / name) for name in ("rss-end.json", "rss-start.json")
                        if (folder / name).is_file()), {})
        if "rss_start_bytes" in partial and "rss_peak_bytes" not in partial:
            partial["rss_peak_bytes"] = proc_hwm(process.pid)
        return {
            **partial, "status": "timeout", "reason": str(error), "started_at": started,
            "wall_seconds": time.monotonic() - clock, "rss_peak_is_partial": task["part"] == "memory",
        }
    sample = read(folder / "result.json")
    sample.update(started_at=started, wall_seconds=time.monotonic() - clock)
    if sample["server_timeout"]:
        if sample["client_query_seconds"] < QUERY_TIMEOUT - 1:
            raise RuntimeError(f"IoTDB reported an early timeout: {folder}")
        return {**sample, "status": "timeout", "reason": sample.get("server_error"),
                "rss_peak_is_partial": task["part"] == "memory"}

    with stdout.open("rb") as stream:
        stream.seek(offset)
        server_log = stream.read().decode("utf-8", errors="replace")
    events = [json.loads(s) for s in re.findall(r"EXPERIMENT_ENGINE:(\{[^\r\n]*\})", server_log)]
    events = [s for s in events if s["query_id"] == sample["engine_query_id"]]
    if sum(s["phase"] == "initial" for s in events) != 1:
        raise ValueError(f"Missing or duplicated server query timer: {folder}")
    sample["engine_query_seconds"] = sum(s["nanoseconds"] for s in events) / 1e9
    sample["engine_timer_segments"] = events
    if task["part"] == "memory":
        sample["rss_increase_bytes"] = max(0, sample["rss_peak_bytes"] - sample["rss_start_bytes"])
    if task["part"] == "ri":
        routes = [json.loads(s) for s in re.findall(r"JOURNAL_OVERLAP:(\{[^\r\n]*\})", server_log)]
        if len(routes) != 1 or routes[0]["incomplete_windows_skipped"] != 0:
            raise ValueError(f"Expected one complete unique-overlap selection: {folder}")
        sample["overlap"] = routes[0]
        sample.update(native_fields(server_log, sample["engine_query_id"]))
        labels = folder / "labels.csv"
        truth = evaluation / "labels.csv"
        sample.update(rand_index=metric(labels, truth), labels_sha256=sha(labels), truth_sha256=sha(truth))
    sample["centers_sha256"] = sha(folder / "centers.tsv")
    sample["status"] = "success"
    return sample


def disk_stat(home, target):
    data = home / "runtime/data"
    files = []
    for path in sorted(data.rglob("*")):
        if not path.is_file() or not path.name.endswith((".tsfile", ".tsfile.resource")):
            continue
        stats = path.stat()
        blocks = getattr(stats, "st_blocks", None)
        files.append({"path": path.relative_to(data).as_posix(), "logical_bytes": stats.st_size,
                      "allocated_bytes": None if blocks is None else blocks * 512})
    if not files or not any(f["path"].endswith(".tsfile") for f in files):
        raise ValueError("No physical TsFile to measure")
    write(target, {"files": files, "logical_bytes": sum(f["logical_bytes"] for f in files),
                   "allocated_bytes": sum(f["allocated_bytes"] for f in files)
                   if all(f["allocated_bytes"] is not None for f in files) else None})


def disk_sample(snapshot, folder):
    # A separate process gives the file scan the same hard budget as a query.
    clock, started = time.monotonic(), timestamp()
    try:
        command([sys.executable, "-B", Path(__file__), "disk-stat",
                 snapshot["path"], folder / "footprint.json"], folder, QUERY_TIMEOUT)
    except subprocess.TimeoutExpired:
        return {"status": "timeout", "reason": "Disk footprint scan exceeded 1000s",
                "started_at": started, "wall_seconds": time.monotonic() - clock}
    sampled = read(folder / "footprint.json")
    return {"status": "success", "disk_logical_bytes": sampled["logical_bytes"],
            "disk_allocated_bytes": sampled["allocated_bytes"],
            "file_count": len(sampled["files"]), "started_at": started,
            "wall_seconds": time.monotonic() - clock}


if __name__ == "__main__":
    # The child needs the same existing script modules when the runner is invoked
    # from a different working directory.
    if len(sys.argv) != 4 or sys.argv[1] != "disk-stat":
        raise SystemExit("Run run_experiments.py for experiments")
    disk_stat(Path(sys.argv[2]), Path(sys.argv[3]))
