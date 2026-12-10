<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Lance scan driver

Build the driver on JDK 17 with `./mvnw -Pspark-4.1,lance package -DskipTests`.
The driver jar uses the Comet plugin and the Lance Spark 0.9.0 connector on the
Spark classpath. Set `spark.comet.scan.lanceNative.enabled=true` to offer
eligible scans to a native library that advertises the `lance-reader` capability.
With stock Comet, Lance Spark reads the original input partitions.

## Released reader bundle

Run `contrib/lance/build-bundle.sh` with JDK 17, Rust and protoc. The bundle
build verifies Comet 1.2.0 against its pinned source commit, then builds its own
`libcomet` with the Lance reader and bundle lockfile. Its Maven assembly combines
the driver and Comet plugin into one jar. Use this jar as the Comet plugin alongside
Lance Spark 0.9.0 on both driver and executors. The output is
`contrib/lance/target/comet-lance-4.1_2.13-0.1.0-SNAPSHOT.jar`.
It contains the native library for the build platform. Both debug and release
builds write to this path.

The release adapter supplies the 1.2.0 partition-data interface and advertises
`lance-reader` in the native library. The Arrow relocation backport lets Lance JNI
and Comet share the Arrow Java allocator namespace. It can be dropped when the
pinned release includes [#7901](https://github.com/apache/datafusion-comet/pull/7901).

## Local Spark parity check

The smoke test uses Spark 4.1, Scala 2.13, Lance Spark 0.9.0, and Python packages
`pyspark`, `pylance` and `pyarrow`. Set `COMET_JAR` to the generated Lance-enabled Comet jar and
`LANCE_JAR` to the Lance Spark connector jar. The JVM reference and native scan run
against the same dataset. The test checks the physical scan node as well as its results.

The opt-in Comet jar and Lance must use one Arrow Java allocator namespace for the C
Data Interface. Put the opt-in Comet jar ahead of the Lance bundle for Arrow, and
Spark's Jackson jars ahead of the Lance bundle for Spark's Scala Jackson module.
Supply the same classpath on the driver and executors.

```sh
spark_jackson=$(find "$SPARK_HOME/jars" -name '*jackson*.jar' | paste -sd: -)
scan_cp="$spark_jackson:$COMET_JAR:$LANCE_JAR"
spark-submit --master 'local[2]' --jars "$COMET_JAR,$LANCE_JAR" \
  --driver-class-path "$scan_cp" \
  --conf "spark.executor.extraClassPath=$scan_cp" \
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager \
  --conf spark.plugins=org.apache.spark.CometPlugin \
  --conf spark.memory.offHeap.enabled=true --conf spark.memory.offHeap.size=1g \
  --conf spark.comet.nativeLoadRequired=true --conf spark.sql.adaptive.enabled=false \
  contrib/lance/tests/spark_scan.py
```

To verify fallback with stock Comet, use the stock Comet jar, the thin Lance
driver jar and the connector jar. Put Spark's Jackson jars first and the Lance
connector ahead of stock Comet on the Java classpath. Run the same smoke test
with `--stock-driver` to check that an enabled scan uses the connector and
reports the missing reader capability.

## Index-aware scans

With the search change enabled by the same Lance scan switch, the driver passes the
connector's scalar-index setting and single-column full-text match options to Lance.
For distributed vector search it preserves each index segment UUID or uncovered
fragment, including per-task refinement. Spark performs the final global top-k.

Run `contrib/lance/tests/spark_search.py` with the same Spark command and
`pylance==14.0.3` for the index fixtures. It compares the released connector with
Comet for a scalar filter, full-text results including scores, and vector top-k
across an indexed segment and a fragment appended after index creation.

Namespace-served hybrid queries retain their Spark reader. Their partitions identify
tables and ranking parameters but do not carry a resolved dataset URI and pinned
snapshot for each side. Native hybrid execution needs a contract for resolving both
sides before combining their candidates with Lance Spark's reciprocal-rank fusion
and tie-breaking rules.
