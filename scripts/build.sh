#!/usr/bin/env bash
# Builds target/raftkv.jar with nothing but a JDK (21+). No Maven required.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf out target && mkdir -p out target
javac -d out --release 25 -Xlint:all $(find src/main/java -name '*.java')
cp -r src/main/resources/. out/
jar --create --file target/raftkv.jar --main-class com.raftkv.Main -C out .
echo "Built target/raftkv.jar"
