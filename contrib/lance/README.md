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

# Native Lance reads (experimental)

Build the Spark module with the `contrib-lance` Maven profile and the native library with
the `contrib-lance` Cargo feature. Supply the released Lance Spark connector for the same
Spark/Scala profile. The ordinary scan uses the connector's planned partitions and a
pinned main-branch snapshot. Runtime filters, credential refresh, grouped partitions,
special projections and unsupported pushdowns keep the connector's own reader.

## Local Spark parity check

The smoke test uses Spark 4.1, Scala 2.13, Lance Spark 0.9.0, and Python packages
`pyspark`, `pylance` and `pyarrow`. Set `COMET_JAR` to the packaged Comet jar,
`LANCE_JAR` to the Lance Spark bundle, and `COMET_LIB_DIR` to the directory containing
the feature-enabled native library. The JVM reference and native scan run against the
same dataset. The test checks the physical scan node as well as its results.

The opt-in Comet jar and Lance must use one Arrow Java allocator namespace for the C
Data Interface. Put the opt-in Comet jar ahead of the Lance bundle for Arrow, and
Spark's Jackson jars ahead of the Lance bundle for Spark's Scala Jackson module.
Supply the same classpath on the driver and executors.

```sh
spark_jackson=$(find "$SPARK_HOME/jars" -name '*jackson*.jar' | paste -sd: -)
scan_cp="$spark_jackson:$COMET_JAR:$LANCE_JAR"
spark-submit --master 'local[2]' --jars "$COMET_JAR,$LANCE_JAR" \
  --driver-class-path "$scan_cp" --driver-library-path "$COMET_LIB_DIR" \
  --conf "spark.executor.extraClassPath=$scan_cp" \
  --conf spark.plugins=org.apache.spark.CometPlugin \
  --conf spark.memory.offHeap.enabled=true --conf spark.memory.offHeap.size=1g \
  --conf spark.comet.nativeLoadRequired=true --conf spark.sql.adaptive.enabled=false \
  contrib/lance/tests/spark_scan.py
```
