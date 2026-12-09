# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Run with spark-submit, the packaged Comet and Lance Spark jars, and pylance."""

import tempfile
from pathlib import Path

import lance
import pyarrow as pa
from pyspark.sql import SparkSession


def check(spark, path):
    table = pa.table({"id": range(12), "label": ["a", None, "c"] * 4, "u": pa.array(range(2**63, 2**63 + 12), pa.uint64())})
    lance.write_dataset(table, path, max_rows_per_file=4, max_rows_per_group=4)
    lance.write_dataset(pa.table({"id": [99], "label": ["later"], "u": pa.array([99], pa.uint64())}), path, mode="append")

    def read(native):
        spark.conf.set("spark.comet.scan.lanceNative.enabled", str(native).lower())
        df = spark.read.format("lance").option("version", "1").load(str(path))
        df = df.where("id >= 2").select("label", "id", "u")
        return df.collect(), df._jdf.queryExecution().executedPlan().toString()

    reference, jvm_plan = read(False)
    actual, native_plan = read(True)
    assert "CometLanceNativeScan" not in jvm_plan, jvm_plan
    assert "CometLanceNativeScan" in native_plan, native_plan
    assert sorted(actual, key=lambda r: r.id) == sorted(reference, key=lambda r: r.id)
    assert sorted(r.id for r in actual) == list(range(2, 12))
    meta = spark.read.format("lance").load(str(path)).select("_fragid")
    assert "CometLanceNativeScan" not in meta._jdf.queryExecution().executedPlan().toString()
    assert len(meta.collect()) == 13


def check_topk(spark, root):
    table = pa.table(
        {"id": [7, 6, 4, 2, 8, 9, 1, 3], "score": [1, 0, 0, 0, 1, 1, 0, 0]}
    )
    for fragment_rows in (8, 4):
        path = root / f"topk-{fragment_rows}.lance"
        lance.write_dataset(table, path, max_rows_per_file=fragment_rows, max_rows_per_group=4)
        source = spark.read.format("lance").option("topN_push_down", "false").load(str(path))
        source.createOrReplaceTempView("topk_input")
        query = spark.sql("""
            SELECT id FROM (
              SELECT id FROM topk_input ORDER BY score, id DESC LIMIT 3 OFFSET 1
            ) selected ORDER BY id
        """)
        assert [r.id for r in query.collect()] == [2, 3, 4]
        plan = query._jdf.queryExecution().executedPlan().toString()
        assert "CometLanceNativeScan" in plan, plan
        assert ("CometTakeOrderedAndProjectExec" in plan) == (fragment_rows == 4), plan


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            check(spark, Path(tmp) / "events.lance")
            check_topk(spark, Path(tmp))
        print("Lance native scan parity passed")
    finally:
        spark.stop()
