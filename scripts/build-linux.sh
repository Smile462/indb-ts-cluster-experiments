#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
engine=${1:?Select iotdb, rocksdb or postgresql}
case "$engine" in iotdb|rocksdb|postgresql) ;; *) echo "Unknown engine" >&2; exit 2;; esac
python_bin=${PYTHON:-python3}
jobs=${JOBS:-4}
read -r project rev < <("$python_bin" -c 'import json,sys;print(*json.load(open("protocol/engines.json"))[sys.argv[1]])' "$engine")
work="$root/build/$engine"
src="$root/build/sources/$engine"
mkdir -p "$root/build/sources" "$work" "$root/programs/clients"
if [[ ! -d "$src/.git" ]]; then
  git init -q "$src"
  git -C "$src" fetch --depth=1 "https://github.com/$project.git" "$rev"
  git -C "$src" checkout -q --detach FETCH_HEAD
fi
[[ $(git -C "$src" rev-parse HEAD) == "$rev" ]] || { echo "Unexpected revision at $src" >&2; exit 1; }
[[ -z $(git -C "$src" status --porcelain --untracked-files=no) ]] || { echo "Source checkout is modified" >&2; exit 1; }
case "$engine" in
iotdb)
  : "${JAVA_HOME:?Set JAVA_HOME to a JDK 11 installation}"
  export PATH="$JAVA_HOME/bin:$PATH"
  (cd "$src" && mvn -pl server -am package -DskipTests -Dcheckstyle.skip=true -Drat.skip=true)
  dist="$src/server/target/iotdb-server-0.13.3"
  dst="$root/programs/iotdb"
  mkdir -p "$dst/lib" "$dst/conf" "$dst/ext/udf"
  cp -a "$dist/lib/." "$dst/lib/"
  cp -a "$dist/conf/." "$dst/conf/"
  [[ -e "$dst/java" ]] || ln -s "$JAVA_HOME" "$dst/java"
  for gav in org.apache.commons:commons-math3:3.5 org.eclipse.collections:eclipse-collections-api:10.4.0 org.eclipse.collections:eclipse-collections:10.4.0; do
    mvn -q org.apache.maven.plugins:maven-dependency-plugin:3.6.1:copy -Dartifact="$gav" -DoutputDirectory="$dst/lib"
  done
  "$python_bin" scripts/setup_baselines.py
  "$python_bin" scripts/build_clients.py --jdk "$JAVA_HOME"
  ;;
rocksdb)
  cmake -S "$src" -B "$work/db" -DCMAKE_BUILD_TYPE=Release -DROCKSDB_BUILD_SHARED=ON -DWITH_TESTS=OFF -DWITH_TOOLS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_GFLAGS=OFF -DFAIL_ON_WARNINGS=OFF -DPORTABLE=ON
  cmake --build "$work/db" --target rocksdb-shared -j "$jobs"
  lib=$(find "$work/db" -name librocksdb.so -print -quit)
  test -f "$lib"
  cmake -S "$src/indb" -B "$work/indb" -DCMAKE_BUILD_TYPE=Release -DROCKSDB_LIBRARY="$lib"
  cmake --build "$work/indb" --target indb_cli -j "$jobs"
  mkdir -p "$root/programs/rocksdb"
  cp "$work/indb/indb_cli" "$root/programs/rocksdb/"
  c++ -std=c++20 -O2 -ffp-contract=off -I"$src/include" -I"$src/indb" -I"$src/indb/core/include" \
    scripts/native/rocks_worker.cpp "$work/indb/libindb_store.a" "$work/indb/libindb_core.a" "$lib" \
    -pthread -Wl,-rpath,"$(dirname "$lib")" -o programs/clients/rocks_worker
  ;;
postgresql)
  prefix="$root/programs/postgresql"
  (cd "$work" && "$src/configure" --prefix="$prefix" --without-icu --without-readline --without-zlib && make -j "$jobs" && make install)
  pg="$prefix/bin/pg_config"
  module="$src/indb"
  inc="$module/vendor/core/include"
  flags=(-fPIC -O2 -I"$inc" -I"$module" -I"$module/extension")
  for unit in "$module"/vendor/core/src/{math,meta,query}.cpp "$module"/extension/bridge.cpp; do
    c++ -std=c++20 -ffp-contract=off "${flags[@]}" -c "$unit" -o "$work/$(basename "${unit%.cpp}").o"
  done
  cc "${flags[@]}" -I"$("$pg" --includedir-server)" -I"$("$pg" --includedir)" -c "$module/extension/indb_tsc.c" -o "$work/indb_tsc.o"
  so="$("$pg" --pkglibdir)/indb_tsc.so"
  c++ -shared "$work"/{math,meta,query,bridge,indb_tsc}.o -o "$so"
  if [[ "$so" != "$prefix/lib/indb_tsc.so" ]]; then ln -sfn "$so" "$prefix/lib/indb_tsc.so"; fi
  mkdir -p "$prefix/indb/sql"
  cp "$module"/sql/{schema,install}.sql "$prefix/indb/sql/"
  ;;
esac
