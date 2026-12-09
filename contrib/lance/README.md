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

# Lance scan bundle

Lance bundle 0.1.0 targets Apache Comet 1.2.0.

Build the Spark 4.1 bundle with `contrib/lance/build-bundle.sh` (JDK 17, Maven wrapper,
Rust, protoc and unzip). Pass `--debug` for a development build. The script checks out
the official release tag in `versions.env` in a temporary directory, verifies its commit, applies the bundle's
patches, then builds Comet and the separate driver module in one Maven reactor after compiling the native library. The output jar under
`contrib/lance/target/` contains the platform's `libcomet`.

The driver's sources, service registrations and provided Lance dependencies belong to
`contrib/lance/spark/pom.xml`. The bundle build passes
`-Dcomet.arrow.relocation.exclude=org/apache/arrow/**` when packaging Comet.
The small `patches/arrow-relocation-exclude.patch` supplies that property for Comet 1.2.0.
Remove the patch when the pinned release includes the property proposed in
[Comet #7901](https://github.com/apache/datafusion-comet/pull/7901).

Use this jar as the Comet plugin, alongside the released Lance Spark connector. Spark
discovers the bundled Lance provider through its service registration. The provider
reads the pinned snapshot and fragments from the connector's planned partitions.
The isolated build copies `reader/` over the planner stub in the pinned checkout
and uses `contrib/lance/Cargo.lock` as that checkout's workspace lockfile.
`cargo build --locked` enforces the bundle's dependency versions.

To reproduce a bundle, check out its release commit, which selects the driver sources,
patches and Comet pin together. A change to Comet main does not advance the pin.
The artifact name includes the bundle version, Comet release, bundle source tree ID, platform and build profile.
For a compatibility update, update the release tag and its expected commit in the bundle, refresh its patches and lockfile,
and verify the packaged reader before releasing the new combination. The standard native
workspace does not depend on the bundle reader.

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
