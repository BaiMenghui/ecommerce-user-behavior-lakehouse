#!/usr/bin/env bash
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
data=$(realpath "${1:-$src/../数据集及代码/cleaned}")
export JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
export SPARK_HOME=${SPARK_HOME:-$HOME/.local/lib/python3.14/site-packages/pyspark}
export SPARK_LOCAL_IP=127.0.0.1
jarfile=${HUDI_JAR:-$HOME/hudi-bigdata/jars/hudi-spark3.3-bundle_2.12-0.14.1.jar}
work=$(mktemp -d "$HOME/stage7.XXXXXXXX")
echo "$work"
cd "$work"
mkdir results
python3 "$src/prepare.py" "$data"
"$JAVA_HOME/bin/javac" -cp "$SPARK_HOME/jars/*" -d . "$src/Bench.java" "$src/FullRewrite.java"
"$JAVA_HOME/bin/jar" cf bench.jar Bench*.class FullRewrite.class
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 2g --class Bench --jars "$jarfile" \
 --conf spark.serializer=org.apache.spark.serializer.KryoSerializer --conf spark.ui.enabled=false \
 --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=4 \
 --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4 bench.jar >spark.log 2>&1 || { tail -60 spark.log; exit 1; }
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --driver-memory 2g --class FullRewrite --jars "$jarfile" \
 --conf spark.serializer=org.apache.spark.serializer.KryoSerializer --conf spark.ui.enabled=false \
 --conf spark.sql.shuffle.partitions=4 --conf spark.default.parallelism=4 \
 --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=4 bench.jar >full.log 2>&1 || { tail -60 full.log; exit 1; }
python3 "$src/commits.py"
python3 "$src/report.py" results
echo "Verified results: $work/results"
