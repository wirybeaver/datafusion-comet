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

"""Check index-aware native scans against the released connector using local Spark."""

import json
import tempfile
from pathlib import Path

import lance
import pyarrow as pa
from pyspark.sql import SparkSession


def compare(spark, query, key):
    def run(enabled):
        spark.conf.set("spark.comet.scan.lanceNative.enabled", str(enabled).lower())
        df = query()
        rows = df.collect()
        return (
            sorted(rows, key=key) if key else rows
        ), df._jdf.queryExecution().executedPlan()

    expected, reference_plan = run(False)
    actual, plan = run(True)
    assert expected and expected == actual, (expected, actual)
    assert "CometLanceNativeScan" not in reference_plan.toString(), reference_plan
    assert "CometLanceNativeScan" in plan.toString(), plan
    return actual, plan


def check(spark, root):
    path = root / "docs.lance"
    table = pa.table({"id": range(120), "body": ["north star", "north", "star"] * 40})
    ds = lance.write_dataset(table, path, max_rows_per_file=40, max_rows_per_group=40)
    ds.create_scalar_index("id", "BTREE")
    ds.create_scalar_index("body", "INVERTED")
    rows, plan = compare(
        spark,
        lambda: (
            spark.read.format("lance")
            .option("use_scalar_index", "false")
            .load(str(path))
            .where("id IN (2, 57, 113)")
            .select("id")
        ),
        lambda row: row.id,
    )
    assert [r.id for r in rows] == [2, 57, 113]
    common = plan.collectLeaves().head().lanceDescriptor().common()
    assert common.hasUseScalarIndex() and not common.getUseScalarIndex()

    match = json.dumps({
        "type": "MATCH", "column": "body", "queryText": "north star",
        "operator": "AND", "boost": 1.0, "maxExpansions": 50, "prefixLength": 0,
    })
    rows, _ = compare(
        spark,
        lambda: (
            spark.read.format("lance")
            .option("fullTextQuery", match)
            .load(str(path))
            .select("id", "_score")
        ),
        lambda row: row.id,
    )
    assert len(rows) == 40

    spark.conf.set(
        "spark.sql.catalog.lancedb", "org.lance.spark.LanceNamespaceSparkCatalog"
    )
    spark.conf.set("spark.sql.catalog.lancedb.impl", "dir")
    spark.conf.set("spark.sql.catalog.lancedb.root", str(root / "catalog"))
    spark.conf.set("spark.sql.catalog.lancedb.executor_credential_refresh", "false")
    spark.conf.set("spark.sql.lance.search.distributed.enabled", "true")
    spark.sql("CREATE NAMESPACE lancedb.default")
    spark.sql("""CREATE TABLE lancedb.default.neighbors
        (id INT NOT NULL, vector ARRAY<FLOAT> NOT NULL, body STRING) USING lance
        TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')""")
    spark.sql(
        "INSERT INTO lancedb.default.neighbors VALUES (0, array(0F,0F,0F,0F), 'north')"
    )
    vector_path = next(
        p.parent
        for p in (root / "catalog").rglob("_versions")
        if "vector" in lance.dataset(p.parent).schema.names
    )
    dataset = lance.dataset(vector_path)

    def append(ids):
        return lance.write_dataset(
            pa.Table.from_pylist(
                [
                    {"id": i, "vector": [float(i), 0.0, 0.0, 0.0], "body": "north"}
                    for i in ids
                ],
                schema=dataset.schema,
            ),
            vector_path,
            mode="append",
        )

    dataset = append(range(1, 256))
    dataset.create_index("vector", "IVF_FLAT", num_partitions=2, metric="L2")
    dataset.create_scalar_index("body", "INVERTED")
    append([256])
    sql = """SELECT id, _distance FROM VECTOR_SEARCH(
        table => 'lancedb.default.neighbors', query_vector => array(255.9,0.0,0.0,0.0),
        columns => array('id'), k => 3, nprobes => 2) ORDER BY _distance, id"""
    rows, _ = compare(spark, lambda: spark.sql(sql), None)
    assert [r.id for r in rows] == [256, 255, 254]

    hybrid = spark.sql("""SELECT id FROM HYBRID_SEARCH(
        table => 'lancedb.default.neighbors', query_vector => array(255.9,0.0,0.0,0.0),
        query => 'north', search_columns => array('body'), columns => array('id'), k => 3)""")
    plan = hybrid._jdf.queryExecution().executedPlan().toString()
    assert "LanceHybridSearchScan" in plan and "CometLanceNativeScan" not in plan, plan


if __name__ == "__main__":
    spark = SparkSession.builder.config(
        "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions"
    ).getOrCreate()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            check(spark, Path(tmp))
        print("Lance scalar, full-text and vector parity passed")
    finally:
        spark.stop()
