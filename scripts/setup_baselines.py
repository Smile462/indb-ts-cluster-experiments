"""Fetch only benchmark source files from the pinned conference artifact and apply recorded edits."""
import argparse
import hashlib
from pathlib import Path
from prepare import source
from runtime import ROOT, read

def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--reference",type=Path)
    args=cli.parse_args()
    for entry in read(ROOT/"protocol/baselines.json"):
        dest=ROOT/"scripts/baselines/adapted"/entry["destination"]
        if dest.is_file() and hashlib.sha256(dest.read_bytes()).hexdigest()==entry["sha256"]:
            continue
        path=source(entry["upstream"],args.reference)
        lines=path.read_text(encoding="utf-8-sig",errors="replace").splitlines(keepends=True)
        for first,last,replacement in reversed(entry.get("edits",[])):
            lines[first:last]=replacement
        data="".join(lines).encode()
        if hashlib.sha256(data).hexdigest()!=entry["sha256"]:
            raise ValueError(f"Baseline source checksum mismatch: {dest.name}")
        dest.parent.mkdir(parents=True,exist_ok=True)
        dest.write_bytes(data)

if __name__=="__main__":main()
