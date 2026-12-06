"""Build and verify the packaged inputs for 8.6 and 8.7 without starting IoTDB."""

import argparse
from collections import Counter
from itertools import chain
import json
from pathlib import Path
import shutil
import sys
import tempfile

from experiment_plan import CHUNK_PAGES, PAGE_POINTS, make_plan, resource_conditions
from iotdb_measurements import csv_values, overlap_layout, prepare_slices, verify_windows
from overlap83_unique import check_geometry, verify_files
from section83_layout import assign
from runtime import sha, table, write

ROOT = Path(__file__).resolve().parents[2]
SECTIONS = ("8.6", "8.7")


def copy_prefix(source, target, size, complete):
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as inp, target.open("wb") as out:
        first = inp.readline()
        if first.startswith((b"Time,", b"\xef\xbb\xbfTime,")):
            out.write(first)
            values = iter(inp)
        else:
            values = chain((first,), inp)
        for timestamp in range(size):
            row = next(values, b"")
            if not row or int(row.partition(b",")[0]) != timestamp:
                raise ValueError(f"{source}: missing or displaced timestamp {timestamp}")
            out.write(row)
        if complete and next(values, b""):
            raise ValueError(f"{source}: unexpected trailing rows")


def check_fragment(path, start, count):
    lines = path.read_bytes().splitlines()
    if lines and lines[0].startswith((b"Time,", b"\xef\xbb\xbfTime,")):
        lines.pop(0)
    if len(lines) != count or any(int(row.partition(b",")[0]) != i for i, row in enumerate(lines, start)):
        raise ValueError(f"Unexpected physical source segment: {path}")


def record_copy(sources, target, source, root):
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    digest = sha(source)
    if sha(target) != digest:
        raise ValueError(f"Copy differs from source: {source}")
    sources[target] = {"source": source.relative_to(root).as_posix(), "source_sha256": digest}


def build_resources(root, folder):
    sources = {}
    conditions = []
    for task in resource_conditions(root, input_section="8.2"):
        names = [Path(name) for name in task["files"]]
        number = task["axis"] == "n"
        expected_points = task["memory_points"]
        offset = 0
        for name in names:
            relative = name.relative_to("data/8.2")
            src, dst = root / name, folder / relative
            if dst not in sources:
                if number:
                    full = task["dataset"] in ("air", "ecg")
                    copy_prefix(src, dst, expected_points, complete=full)
                    if full and sha(dst) != sha(src):
                        raise ValueError(f"Full quantity input differs from original: {src}")
                    sources[dst] = {"source": name.as_posix(), "source_sha256": sha(src),
                                    "copied_rows": expected_points, "prefix": not full}
                else:
                    record_copy(sources, dst, src, root)
                    count = min(PAGE_POINTS, expected_points - offset)
                    check_fragment(dst, offset, count)
                    offset += count
        if not number and offset != expected_points:
            raise ValueError(f"Length dataset does not have the intended row count: {names[0]}")
        row = {k: task[k] for k in ("dataset", "axis", "x", "n", "l", "k", "a", "b",
                                      "disk_points", "memory_points")}
        row["input_path"] = (relative if number else names[0].parent.relative_to("data/8.2")).as_posix()
        conditions.append(row)

    if not conditions:
        raise ValueError("Prepare at least one performance dataset first")
    table(folder / "conditions.csv", conditions)
    return sources, dict(Counter(x["axis"] for x in conditions))


def store_layout(folder, state, chunks, groups, geometry):
    by_index = {}
    expected_chunks = []
    for chunk, metadata in zip(chunks, groups):
        members = []
        for filename, (a, b, count, digest) in zip(chunk["pages"], metadata):
            path = Path(filename)
            index = int(path.stem.split("-")[-1])
            page = {"page_index": index, "file": path.relative_to(folder).as_posix(),
                    "start_time": a, "end_time": b, "physical_rows": count,
                    "csv_sha256": sha(path), "data_sha256": digest}
            members.append(index)
            by_index[index] = page
        expected_chunks.append(members)
    pages = [by_index[k] for k in sorted(by_index)]
    ordered_chunks = assign(pages, CHUNK_PAGES)
    if [[p["page_index"] for p in group] for group in ordered_chunks] != expected_chunks:
        raise ValueError("Saved Page-to-Chunk layout differs from construction")
    if check_geometry(pages, state["l"], state["points"], 1, 5000) != geometry:
        raise ValueError("Saved physical geometry differs from construction")
    chunk_rows = [
        {"chunk_id": g[0]["chunk_id"], "ordered_lane": g[0]["ordered_lane"], "pages": len(g),
         "start_time": g[0]["start_time"], "end_time": g[-1]["end_time"],
         "physical_rows": sum(p["physical_rows"] for p in g),
         "page_indices": [p["page_index"] for p in g]}
        for g in ordered_chunks
    ]
    layout = {
        **{k: state[k] for k in ("dataset", "points", "l", "k")},
        "page_points": PAGE_POINTS, "g": CHUNK_PAGES, "overlap_length": 5000,
        "geometry": geometry, "pages": pages, "chunks": chunk_rows,
    }
    write(folder / "layout.json", layout)
    table(folder / "page-manifest.csv", pages)
    table(folder / "chunk-manifest.csv",
          [{**c, "page_indices": ";".join(str(i) for i in c["page_indices"])} for c in chunk_rows])
    physical = {"chunks": [
        {"a": c["start_time"], "b": c["end_time"], "chunk_payload": c["pages"] > 1,
         "pages": [{"a": by_index[i]["start_time"], "b": by_index[i]["end_time"]}
                   for i in c["page_indices"]]}
        for c in chunk_rows
    ]}
    return pages, chunk_rows, physical


def build_quality(root, folder):
    plan = make_plan(root, "8.7")
    sources = {}
    summary = {}
    for state in plan["states"].values():
        dataset = state["dataset"]
        original = f"data/8.5/{dataset}"
        dest = folder / dataset
        canonical = {**state, "files": [f"{original}/import.csv"],
                     "samples": f"{original}/samples.tsv", "labels": f"{original}/labels.csv"}
        for name in ("import.csv", "samples.tsv", "labels.csv"):
            record_copy(sources, dest / name, root / original / name, root)
        tasks = [task for task in plan["tasks"] if task["state"] == state["id"]]
        chunks, expected, geometry = overlap_layout(root, canonical, dest)
        pages, chunk_rows, physical = store_layout(dest, state, chunks, expected, geometry)
        canonical_rows = [f"{ts},{value!r}\n".encode("ascii")
                          for ts, value in enumerate(csv_values(root, canonical))]
        verification = verify_files(pages, canonical_rows, actual_path=lambda p: dest / p["file"])
        verify_windows(physical, tasks)
        prepare_slices(root, canonical, tasks, dest / "windows")
        windows = []
        for window, start, end in sorted({(t["window"], t["start"], t["end"]) for t in tasks}):
            eval_dir = dest / "windows" / f"window_{window}"
            truth = (eval_dir / "labels.csv").read_text(encoding="utf-8").splitlines()
            windows.append({
                "window": window, "start": start, "end_exclusive": end,
                "query_a": start * state["l"], "query_b": end * state["l"] - 1,
                "samples": end - start, "class_counts": json.dumps(Counter(truth), sort_keys=True),
                "samples_sha256": sha(eval_dir / "samples.tsv"),
                "labels_sha256": sha(eval_dir / "labels.csv"),
            })
        if len(windows) != 3:
            raise ValueError(f"Expected three quality windows for {dataset}")
        table(dest / "window-manifest.csv", windows)
        summary[dataset] = {**verification, "pages": len(pages), "chunks": len(chunk_rows), "windows": 3}
        print(f"[8.7] {dataset}: {len(canonical_rows):,} points, {len(pages)} Pages, "
              f"{len(chunk_rows)} Chunks and 3 windows", flush=True)
    (folder / "README.md").write_text(
        "# §8.7 实验输入\n\n"
        "Air（ChlorineConcentration）、ECG（ECG5000）、FreezerRegularTrain、Haptics 各有一套目录。"
        "每套保存 §8.5 原始导入 CSV、样本矩阵和真实标签。\n\n"
        "`pages` 按唯一时间戳重叠方案构造，保留所有原始观测。"
        "`layout.json`、`page-manifest.csv` 和 `chunk-manifest.csv` 记录 Page 及 Chunk 的顺序、范围和成员。"
        "`windows` 保存三个窗口的样本及真实标签切片，`window-manifest.csv` 记录索引、实际 SQL 区间和类别分布。"
        "清单里的数据路径相对数据集目录。\n\n"
        "运行时用已构造的 Page 生成 TsFile，并将窗口标签切片复制进该轮归档。"
        "根目录的 `manifest.json` 记录所有文件的字节数和 SHA-256。\n",
        encoding="utf-8",
    )
    return sources, summary


def seal(section, folder, sources, summary):
    files = {
        file.relative_to(folder).as_posix(): {
            "bytes": file.stat().st_size, "sha256": sha(file), **sources.get(file, {})
        }
        for file in sorted(folder.rglob("*")) if file.is_file()
    }
    write(folder / "manifest.json", {
        "schema": "sections86-87-input-v1", "section": section, "summary": summary, "files": files,
    })
    print(f"[{section}] {len(files):,} verified files", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sections", choices=SECTIONS, nargs="+", default=SECTIONS)
    parser.add_argument("--verify", action="store_true", help="Check already packaged inputs")
    args = parser.parse_args()
    chosen = [section for section in SECTIONS if section in args.sections]
    data = ROOT / "data"
    if not args.verify:
        for section in chosen:
            if (data / section).exists():
                raise FileExistsError(f"Prepared inputs already exist: {data / section}; use --verify")
        with tempfile.TemporaryDirectory(prefix=".sections86-87-", dir=data) as staging:
            stage = Path(staging)
            for section in chosen:
                folder = stage / section
                folder.mkdir()
                prepare = build_resources if section == "8.6" else build_quality
                sources, summary = prepare(ROOT, folder)
                seal(section, folder, sources, summary)
            for section in chosen:
                if (data / section).exists():
                    raise FileExistsError(data / section)
                (stage / section).rename(data / section)
    from run_experiments import create_plan, verify_input_packages
    verified = verify_input_packages(create_plan(chosen, "all"))
    print(f"Verified {len(verified):,} input files and manifests for {', '.join(chosen)}.", flush=True)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
