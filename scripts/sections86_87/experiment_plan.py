"""Fixed experiment matrices. Paths are relative to the shared experiment root."""

from pathlib import Path

REPEATS = 5
QUERY_TIMEOUT = 1000
PAGE_POINTS = 10_240
CHUNK_PAGES = 8
SEED = 24_301
QUALITY_METHODS = ("Page-K", "Page-M", "Chunk-K", "Chunk-M")
METHODS = ("Raw-K", "Raw-M", *QUALITY_METHODS)
STORAGE_STATES = ("S0", "SP", "SH")
THRESHOLDS = tuple(f"{step / 10:.1f}" for step in range(1, 11))

# Default l, k, quantity sweep, point count in the length sweep, original
# 8.2.2 server window starts for 0.5l, l, 2l, 3l, 4l, 5l.
RESOURCE_DATA = {
    "gw": (192, 3, range(500, 5001, 500), 1_095_360,
           (242121, 83580, 17458, 31143, 77568, 5760)),
    "ty": (96, 3, range(1000, 10001, 1000), 1_002_240,
           (91872, 118272, 2880, 15264, 28800, 0)),
    "air": (166, 3, (*range(400, 4001, 400), 4307), 714_962,
            (448419, 606196, 249738, 412827, 110372, 69363)),
    "ecg": (140, 5, range(500, 5001, 500), 700_000,
            (59011, 56890, 3493, 1837, 39814, 10125)),
}

# Sample count, l, k, and half-open evaluation windows for the four UCR inputs.
QUALITY_DATA = {
    "ChlorineConcentration": (4307, 166, 3, ((646, 1507), (1714, 2575), (2800, 3661))),  # Air
    "ECG5000": (5000, 140, 5, ((369, 1369), (2240, 3240), (3250, 4250))),
    "FreezerRegularTrain": (3000, 301, 2, ((0, 135), (135, 270), (1507, 1642))),
    "Haptics": (463, 1092, 5, ((69, 161), (185, 277), (299, 391))),
}


def resource_conditions(root, input_section="8.6"):
    for dataset, (length, k, quantities, length_points, starts) in sorted(RESOURCE_DATA.items()):
        if not (root / "data" / input_section / dataset).is_dir():
            continue
        directory = Path("data") / input_section / dataset
        source = (directory / "sequence_number" / f"{dataset}.csv").as_posix()
        maximum = quantities[-1] * length
        for n in quantities:
            yield {
                "dataset": dataset, "axis": "n", "x": n, "n": n, "l": length, "k": k,
                "a": 0, "b": n * length - 1, "files": [source],
                "disk_points": n * length, "memory_points": maximum,
            }
        if not (root / directory / "sequence_length").is_dir():
            continue
        lengths = (length // 2, length, length * 2, length * 3, length * 4, length * 5)
        for width, start in zip(lengths, starts):
            source_directory = directory / "sequence_length" / f"l_{width}"
            names = sorted((root / source_directory).glob("*.csv"))
            expected_count = (length_points + PAGE_POINTS - 1) // PAGE_POINTS
            if len(names) != expected_count:
                raise ValueError(f"{source_directory}: expected {expected_count} input CSVs")
            if any(p.name.split("_", 1)[0] != f"{i:04d}" for i, p in enumerate(names)):
                raise ValueError(f"{source_directory}: unexpected source file order")
            yield {
                "dataset": dataset, "axis": "l", "x": width, "n": 400, "l": width, "k": k,
                "a": start, "b": start + 400 * width - 1,
                "files": [p.relative_to(root).as_posix() for p in names],
                "disk_points": length_points, "memory_points": length_points,
            }


def make_plan(root, section, part="all", pilot=False):
    tasks = []
    states = {}
    if section == "8.6":
        for condition in resource_conditions(root):
            dataset, axis, x = (condition[field] for field in ("dataset", "axis", "x"))
            if pilot and (dataset, axis, x) != ("air", "n", 400):
                continue
            common = {k: condition[k] for k in ("dataset", "axis", "x", "n", "l", "k", "a", "b")}
            for stage, methods, points in (
                ("disk", STORAGE_STATES, condition["disk_points"]),
                ("memory", METHODS, condition["memory_points"]),
            ):
                if part not in ("all", stage):
                    continue
                for method in methods:
                    storage = method if stage == "disk" else "SH"
                    state_id = f"{axis}-{dataset}-l{common['l']}-p{points}-{storage}"
                    states[state_id] = {
                        "id": state_id, "dataset": dataset, "points": points,
                        "l": common["l"], "k": common["k"], "storage": storage,
                        "files": condition["files"], "overlap": False,
                    }
                    tasks.append({
                        **common, "part": stage, "method": method, "state": state_id,
                        "id": f"{axis}-{dataset}-{x}-{method}", "theta": "0.8",
                    })
    elif section == "8.7":
        for dataset, (n, length, k, windows) in QUALITY_DATA.items():
            if pilot and dataset != "ChlorineConcentration":
                continue
            directory = f"data/8.7/{dataset}"
            state_id = f"overlap-{dataset}-SH"
            states[state_id] = {
                "id": state_id, "dataset": dataset, "points": n * length, "l": length, "k": k,
                "storage": "SH", "files": [f"{directory}/import.csv"], "overlap": True,
                "samples": f"{directory}/samples.tsv", "labels": f"{directory}/labels.csv",
                "layout": f"{directory}/layout.json",
            }
            for window, (start, end) in enumerate(windows, 1):
                if pilot and window != 1:
                    continue
                thresholds = ("0.2", "0.8", "1.0") if pilot else THRESHOLDS
                for theta in thresholds:
                    for method in QUALITY_METHODS:
                        tasks.append({
                            "id": f"{dataset}-w{window}-t{theta}-{method}", "part": "ri",
                            "method": method, "theta": theta, "state": state_id, "dataset": dataset,
                            "window": window, "start": start, "end": end, "n": end - start,
                            "l": length, "k": k, "a": start * length, "b": end * length - 1,
                        })
    else:
        raise ValueError(f"Unsupported section {section}")
    return {"section": section, "pilot": pilot, "part": part, "protocol": {
        "warmup": 1, "formal_repeats": REPEATS, "query_timeout_seconds": QUERY_TIMEOUT,
        "page_points": PAGE_POINTS, "chunk_pages": CHUNK_PAGES, "seed": SEED,
    }, "states": states, "tasks": tasks}
