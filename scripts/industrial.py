"""Build the published anonymous quantity-sweep inputs from the conference Git LFS objects."""
import argparse
import hashlib
import shutil
import tempfile
import urllib.request
from pathlib import Path
from runtime import ROOT, sha

REF = "e442890cf376e6188b33b614060c22d0faf9d693"
SOURCES = {
    "gw": ("6d41418122c3b55c014703f5c268e89b26f3bf4bff52d87f969d38449cc93f2f",
           "3a1a8aca9b51e8e8979f7058ffdaab3d1d59bd2a082c5c6f8aa42fb6ef37522f"),
    "ty": ("f21655fcb3d0fd9505b9743cf1542e19d5171aca1dcf1e37c737869b18b3f44d",
           "55c41b259bd67e12c30ac0c834e907ada7d75c67f3c55fa8691d09261a2494d8"),
}
LEGACY = {"gw":"1bf056dcb55684d21c4dedaad1703b8c074c0559ca00479169babfbdaeaf67c6",
          "ty":"aca1ff58cf0863bb37f6ece2a4afdb90201b627d5da228f2b09efb22a3da9dbd"}

def prepare(ds, local=None):
    name = f"anonymous-{ds.upper()}.csv"
    final = ROOT/"data"/"8.2"/ds/"sequence_number"/f"{ds}.csv"
    original_hash, output_hash = SOURCES[ds]
    if final.is_file() and sha(final)==output_hash:
        return final
    final.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=final.parent) as temp:
        temp=Path(temp)
        if local:
            source=local/name
        else:
            source=temp/name
            url=f"https://media.githubusercontent.com/media/indb-ts-cluster/indb-ts-cluster/{REF}/opensource-data/{name}"
            with urllib.request.urlopen(url,timeout=180) as inp, source.open("wb") as out:
                shutil.copyfileobj(inp,out)
        if sha(source)!=original_hash:
            raise ValueError(f"{name}: wrong LFS object")
        with source.open("rb") as inp,(temp/"number.csv").open("wb") as out:
            next(inp)
            for i in range(9_600_000):
                line=next(inp).rstrip(b"\r\n")
                if int(line.partition(b",")[0])!=i:raise ValueError(f"Unexpected timestamp at {i}")
                out.write(line+b"\n")
        if sha(temp/"number.csv")!=output_hash:raise ValueError("Quantity stream checksum mismatch")
        (temp/"number.csv").replace(final)
    return final

if __name__=="__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("datasets",choices=SOURCES,nargs="+")
    cli.add_argument("--offline",type=Path,help="Folder containing the two downloaded LFS objects")
    args=cli.parse_args()
    for ds in args.datasets:print(prepare(ds,args.offline))
