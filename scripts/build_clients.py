"""Compile measurement clients and timing instrumentation against a staged IoTDB server."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import zipfile
from runtime import ROOT

def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--programs",type=Path,default=ROOT/"programs")
    cli.add_argument("--jdk",type=Path,required=True)
    args=cli.parse_args()
    programs=args.programs.resolve()
    javac=args.jdk/"bin"/("javac.exe" if os.name=="nt" else "javac")
    clients=programs/"clients"
    classes=clients/"java"
    classes.mkdir(parents=True,exist_ok=True)
    lib=programs/"iotdb/lib"
    if not list(lib.glob("iotdb-server-*.jar")):raise FileNotFoundError(f"Build the server into {lib} first")
    baseline=ROOT/"scripts/baselines/adapted/java"
    if not (baseline/"org/FrOKShape.java").exists():raise FileNotFoundError("Run scripts/setup_baselines.py first")
    common=[javac,"--release","11","-encoding","UTF-8","-cp",str(lib/"*")]
    java=ROOT/"scripts/java"
    subprocess.run([*common,"-d",classes,java/"ExperimentClient.java",java/"JournalInspect.java",*sorted(baseline.rglob("*.java"))],check=True)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([*common,"-d",tmp,java/"ExperimentTimingAgent.java",java/"ExperimentTimingProbe.java"],check=True)
        with zipfile.ZipFile(clients/"engine-timing-agent.jar","w",zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("META-INF/MANIFEST.MF","Manifest-Version: 1.0\r\nPremain-Class: experiment.timing.ExperimentTimingAgent\r\n\r\n")
            for file in Path(tmp).rglob("*.class"):archive.write(file,file.relative_to(tmp).as_posix())
    udf=programs/"iotdb/ext/udf"
    udf.mkdir(parents=True,exist_ok=True)
    shutil.copy2(ROOT/"vendor/raw-clustering-udf.jar",udf/"raw-clustering-udf.jar")
    print(f"Compiled clients in {clients}")

if __name__=="__main__":main()
