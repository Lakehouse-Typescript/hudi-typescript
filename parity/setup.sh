#!/bin/sh
# Gets Spark, hudi-rs, and the tables that Hudi ships as test data. Needs Java 17, Python 3 and git.
set -e
cd "$(dirname "$0")"
work="${PARITY_WORK:-$PWD/.work}"
hudi="${HUDI_VERSION:-1.2.1}"
mirror="${MAVEN_MIRROR:-https://repo1.maven.org/maven2}"
mkdir -p "$work"
[ -d "$work/venv" ] || python3 -m venv "$work/venv"
"$work/venv/bin/pip" install -q pyspark==3.5.8 pyarrow hudi
jar="hudi-spark3.5-bundle_2.12-$hudi.jar"
[ -f "$work/$jar" ] || curl -fL -o "$work/$jar" "$mirror/org/apache/hudi/hudi-spark3.5-bundle_2.12/$hudi/$jar"
[ -d "$work/hudi" ] || git clone -q --depth 1 --branch "release-$hudi" https://github.com/apache/hudi "$work/hudi"
[ -d "$work/hudi-rs" ] || git clone -q --depth 1 https://github.com/apache/hudi-rs "$work/hudi-rs"
"$work/venv/bin/python" -I unpack_tables.py "$work/corpus" "$work/hudi" "$work/hudi-rs"
"$work/venv/bin/python" -I spark_answers.py "$work/corpus" "$work/$jar" 0 1
