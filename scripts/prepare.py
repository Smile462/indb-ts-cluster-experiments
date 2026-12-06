"""Prepare conference reference series, native DB input, and per-condition layouts."""
import argparse
import csv
import hashlib
import itertools
import math
import shutil
import tempfile
import urllib.request
from pathlib import Path

from runtime import ROOT, read, sha, table, write
import complementary83
import overlap83_unique
from section83_layout import assign

DATA = ROOT / "data"
SPEC = read(ROOT / "protocol/datasets.json")
REF = "9bb34ed93f46ebb2fcb5b6dd032eb3dfdec2317c"
RAW = f"https://raw.githubusercontent.com/KennyL0423/MShapeRelated/{REF}"
PERFORMANCE = {"air": ("ChlorineConcentration", "5190184cba71d44c4e3fcb5cf032e8a3ba123e8960de400dd186da91bcaaa689"),
               "ecg": ("ECG5000", "4e3099a4c9c26d33a6e04f50b6cb41df8badac559ae387ec9004818e50cc6927")}


def source(rel, reference):
    if reference:
        return reference / rel
    cached = DATA / ".reference" / rel
    if not cached.exists():
        cached.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cached.parent, delete=False) as out:
            temp = Path(out.name)
            try:
                with urllib.request.urlopen(f"{RAW}/{rel}", timeout=120) as inp:
                    shutil.copyfileobj(inp, out)
            except BaseException:
                out.close()
                temp.unlink(missing_ok=True)
                raise
        temp.replace(cached)
    return cached


def quality(name, reference):
    spec = SPEC[name]
    final = DATA / "8.5" / name
    def verify(folder):
        for filename, digest in spec["sha256"].items():
            if sha(folder / filename) != digest:
                raise ValueError(f"{folder / filename} differs from the benchmark input")
    if final.exists():
        verify(final)
        return final
    final.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=final.parent) as stage:
        folder = Path(stage) / name
        folder.mkdir()
        numeric = source("datasets/time_series/" + spec["filename"], reference)
        labels = source("labels/" + spec["filename"], reference)
        with numeric.open(encoding="utf-8-sig", newline="") as inp, (folder/"import.csv").open("wb") as flat, (folder/"samples.tsv").open("wb") as samples:
            reader = csv.reader(inp)
            next(reader)
            flat.write(b"Time,root.s85.d0.s0\n")
            series = []
            count = 0
            for timestamp, token in reader:
                if int(timestamp) != count or not math.isfinite(float(token)):
                    raise ValueError(f"{numeric}: invalid observation at {count}")
                series.append(token)
                flat.write(f"{count},{token}\n".encode("ascii"))
                count += 1
                if len(series) == spec["l"]:
                    samples.write(("\t".join(series) + "\r\n").encode("ascii"))
                    series.clear()
            if series or count != spec["n"] * spec["l"]:
                raise ValueError(f"{name}: unexpected dimensions")
        truth = labels.read_text(encoding="utf-8-sig").splitlines()
        if len(truth) != spec["n"] or len(set(truth)) != spec["k"]:
            raise ValueError(f"{name}: unexpected label count")
        (folder/"labels.csv").write_bytes(("\r\n".join(truth) + "\r\n").encode("ascii"))
        verify(folder)
        folder.rename(final)
    return final


def perf_stream(dataset, reference):
    if dataset not in PERFORMANCE:
        from industrial import prepare
        return prepare(dataset)
    import pandas as pd
    name, digest = PERFORMANCE[dataset]
    source_dir = quality(name, reference)
    dest = DATA / "streams" / f"{dataset}.csv"
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        frame = pd.read_csv(source_dir / "import.csv", engine="c")
        with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as tmp:
            temp = Path(tmp.name)
        frame.to_csv(temp, header=False, index=False, lineterminator="\n")
        if sha(temp) != digest:
            temp.unlink()
            raise ValueError(f"{dataset}: numeric parser does not reproduce the reference performance stream")
        temp.replace(dest)
    if sha(dest) != digest:
        raise ValueError(f"Unexpected input hash: {dest}")
    return dest


def rows_from(file, count):
    rows = []
    with file.open("rb") as inp:
        for i in range(count):
            row = inp.readline().rstrip(b"\r\n")
            stamp, sep, value = row.partition(b",")
            if not sep or int(stamp) != i or not math.isfinite(float(value)):
                raise ValueError(f"{file}: expected finite observation with timestamp {i}")
            rows.append(row)
    return rows


def prepare_performance(ds, reference):
    from sections86_87.experiment_plan import RESOURCE_DATA, PAGE_POINTS
    length, _, _, size, _ = RESOURCE_DATA[ds]
    stream = perf_stream(ds, reference)
    final = DATA / "8.2" / ds
    if (final/"sequence_length").exists():
        raise FileExistsError(f"Length inputs already exist in {final}")
    final.parent.mkdir(parents=True, exist_ok=True)
    alias = {"gw": "jinfeng", "ty": "tianyuan"}.get(ds, ds)
    source_file = stream if ds in PERFORMANCE else DATA / "private" / ds / "length.csv"
    rows = rows_from(source_file, size)
    if ds not in PERFORMANCE:
        from industrial import LEGACY
        if hashlib.sha256(b"\n".join(rows)+b"\n").hexdigest()!=LEGACY[ds]:
            raise ValueError(f"{source_file}: expected the processed length/layout input, see README")
    with tempfile.TemporaryDirectory(dir=final.parent) as temp:
        folder = Path(temp) / ds
        number = folder / "sequence_number" / f"{ds}.csv"
        number.parent.mkdir(parents=True)
        shutil.copyfile(stream, number)
        for width in (length//2, length, 2*length, 3*length, 4*length, 5*length):
            dest = folder / "sequence_length" / f"l_{width}"
            dest.mkdir(parents=True)
            for i, offset in enumerate(range(0, size, PAGE_POINTS)):
                (dest/f"{i:04d}_{i}.csv").write_bytes(f"Time,root.{alias}.d0.s0\r\n".encode() +
                    b"\r\n".join(rows[offset:offset+PAGE_POINTS]) + b"\r\n")
        if final.exists():
            (folder/"sequence_length").rename(final/"sequence_length")
        else:
            folder.rename(final)


def layout(dataset, kind, total, length, ratio, overlap):
    target = DATA / "layouts" / dataset / kind / f"r{ratio}-d{overlap}"
    if (target / "layout.json").is_file():
        return target
    if dataset in PERFORMANCE:
        source_file = DATA / "8.2" / dataset / "sequence_number" / f"{dataset}.csv"
    else:
        source_file = DATA / "private" / dataset / "length.csv"
    values = rows_from(source_file, total)
    if dataset not in PERFORMANCE:
        expected = {"gw":"bfc34062619249311236a22a96c4a463667a5415ddd50f52149b309ecd26489b",
                    "ty":"daa5035c11baa191eae5351cf643779de47214b69cd6e5cf0f526eab882e7cfa"}
        if hashlib.sha256(b"\n".join(values)+b"\n").hexdigest()!=expected[dataset]:
            raise ValueError("The layout input differs from the original processed stream")
    alias = {"gw": "jinfeng", "ty": "tianyuan"}.get(dataset, dataset)
    if kind == "complementary_ratio":
        bounds, _ = complementary83.boundaries(total, length, ratio)
        pages = [range(a,b) for a,b in zip(bounds,bounds[1:])]
    else:
        pages, _ = overlap83_unique.construct(total, ratio, overlap)
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as temp:
        folder = Path(temp) / "new"
        folder.mkdir()
        records = []
        for i, stamps in enumerate(pages):
            filename = f"page_{i:05d}.csv"
            page = folder / filename
            with page.open("wb") as out:
                out.write(f"Time,root.{alias}.d0.s0\n".encode())
                out.writelines(values[t] + b"\n" for t in stamps)
            records.append(dict(page_index=i, start_time=stamps[0], end_time=stamps[-1],
                physical_rows=len(stamps), file=str(target/filename), csv_sha256=sha(page)))
        assign(records, 8)
        stats = (complementary83.check_geometry(records,length,total,ratio) if kind=="complementary_ratio"
                 else overlap83_unique.check_geometry(records,length,total,ratio,overlap))
        table(folder/"page-manifest.csv", records)
        write(folder/"layout.json", {"target_pages_per_chunk":8, "geometry":stats})
        folder.rename(target)
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["quality", "performance"])
    parser.add_argument("datasets", nargs="+", help="Dataset names or 'all' (public inputs)")
    parser.add_argument("--reference", type=Path, help="Offline checkout of the pinned conference artifact")
    args = parser.parse_args()
    names = (sorted(SPEC if args.kind=="quality" else PERFORMANCE) if args.datasets==["all"] else args.datasets)
    for name in names:
        if args.kind=="quality":
            quality(name,args.reference)
        else:
            prepare_performance(name,args.reference)
        print(f"Prepared {name}", flush=True)
