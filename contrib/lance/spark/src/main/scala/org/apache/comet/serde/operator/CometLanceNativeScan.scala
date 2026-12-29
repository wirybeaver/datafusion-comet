/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.serde.operator

import scala.jdk.CollectionConverters._

import org.lance.ipc.FullTextQuery
import org.lance.spark.{LanceRuntime, LanceSparkReadOptions}
import org.lance.spark.read.{LanceInputPartition, LanceScan}
import org.lance.spark.search.{LanceDistributedSearchInputPartition, LanceDistributedSearchScan}
import org.lance.spark.utils.BlobUtils

import org.apache.spark.sql.comet.{CometLanceNativeScanExec, CometNativeExec, SerializedPlan}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField}

import org.apache.comet.ConfigEntry
import org.apache.comet.lance.{LanceScanConf, LanceScanExec}
import org.apache.comet.serde.{CometOperatorSerde, Compatible, OperatorOuterClass, SupportLevel}
import org.apache.comet.serde.OperatorOuterClass.Operator

object CometLanceNativeScan extends CometOperatorSerde[LanceScanExec] {

  val LanceScanTypeUrl = "type.googleapis.com/comet.contrib.lance.LanceScan"

  case class LancePlan(
      common: OperatorOuterClass.LanceScanCommon,
      partitions: Seq[OperatorOuterClass.LanceScanPartition])

  val LanceSearchTypeUrl = "type.googleapis.com/comet.contrib.lance.LanceSearchScan"

  // A basic reader would silently ignore search fields it cannot decode.
  def typeUrl(scan: BatchScanExec): String = scan.scan match {
    case s: LanceScan
        if s.readOptions().getFullTextQuery == null && s.readOptions().isUseScalarIndex =>
      LanceScanTypeUrl
    case _ => LanceSearchTypeUrl
  }

  private val virtualColumns = Set(
    "_fragid",
    "_rowid",
    "_rowaddr",
    "_score",
    "_row_created_at_version",
    "_row_last_updated_at_version")

  private def supportedColumn(field: StructField, synthetic: Set[String]): Boolean = {
    if ((virtualColumns(field.name) && !synthetic(field.name)) || field.name.contains(".") ||
      field.name.endsWith("__blob_pos") || field.name.endsWith("__blob_size") ||
      BlobUtils.isBlobReadColumn(field)) {
      return false
    }
    field.dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          StringType | BinaryType =>
        true
      case _ => false
    }
  }

  def readPlan(scan: BatchScanExec): Either[String, LancePlan] = {
    val schema = scan.scan.readSchema()
    val synthetic = scan.scan match {
      case _: LanceDistributedSearchScan => Set("_rowid", "_distance")
      case s: LanceScan if s.readOptions().getFullTextQuery != null => Set("_score")
      case _ => Set.empty[String]
    }
    if (schema.isEmpty || !schema.fields.forall(supportedColumn(_, synthetic))) {
      return Left("unsupported Lance projection")
    }

    val inputs = scan.inputPartitions
    if (inputs.isEmpty) {
      return Left("expected nonempty Lance partitions")
    }
    inputs.head match {
      case _: LanceDistributedSearchInputPartition =>
        return vectorPlan(scan, inputs.map(_.asInstanceOf[LanceDistributedSearchInputPartition]))
      case _: LanceInputPartition =>
      case _ => return Left("unsupported Lance input partition")
    }
    val partitions = inputs.map(_.asInstanceOf[LanceInputPartition])
    // LanceScan creates every partition from the same pinned options and pushdowns.
    val first = partitions.head
    val opts = first.getReadOptions
    if (first.getPushedAggregation.isPresent || first.getTopNSortOrders.isPresent) {
      return Left("unsupported Lance pushdown")
    }
    if (!canOpen(opts, first.getNamespaceImpl)) {
      return Left("unsupported Lance snapshot or credentials")
    }

    val common = commonData(scan, first.getScanId, opts, first.getInitialStorageOptions)
    opts.getFullTextQuery match {
      case null =>
      case q: FullTextQuery.MatchQuery if !q.getDocumentGranularity.isPresent =>
        val text = OperatorOuterClass.LanceTextMatch
          .newBuilder()
          .setColumn(q.getColumn)
          .setQuery(q.getQueryText)
          .setBoost(q.getBoost)
          .setMaxExpansions(q.getMaxExpansions)
          .setPrefixLength(q.getPrefixLength)
          .setMatchAllTerms(q.getOperator.name() == "AND")
        q.getFuzziness.ifPresent(n => text.setFuzziness(n.intValue()))
        common.setTextMatch(text)
      case _ => return Left("unsupported Lance full-text query")
    }
    first.getWhereCondition.ifPresent(sql => common.setFilterSql(sql))
    first.getLimit.ifPresent(n => common.setLimit(n.longValue()))
    first.getOffset.ifPresent(n => common.setOffset(n.longValue()))
    Right(
      LancePlan(
        common.build(),
        partitions.map { p =>
          OperatorOuterClass.LanceScanPartition
            .newBuilder()
            .setPartitionIndex(p.getPartitionId)
            .addAllFragmentIds(p.getLanceSplit.getFragments)
            .build()
        }))
  }

  private def canOpen(opts: LanceSparkReadOptions, namespace: String): Boolean =
    opts.getRef != null && opts.getRef.isMain && opts.getRef.getVersionNumber.isPresent &&
      (namespace == null || !opts.isExecutorCredentialRefresh || !LanceRuntime
        .useNamespaceOnWorkers(namespace))

  private def commonData(
      scan: BatchScanExec,
      id: String,
      opts: LanceSparkReadOptions,
      initial: java.util.Map[String, String]): OperatorOuterClass.LanceScanCommon.Builder = {
    val common = OperatorOuterClass.LanceScanCommon
      .newBuilder()
      .setScanId(id)
      .setSessionCacheScope(CometLanceNativeScanExec.sessionCacheScope(
        scan,
        Option(opts.getCatalogName).getOrElse(LanceRuntime.DEFAULT_CATALOG)))
      .setDatasetUri(opts.getDatasetUri)
      .setResolvedVersion(opts.getRef.getVersionNumber.get)
      .setBatchSize(opts.getBatchSize)
      .setUseScalarIndex(opts.isUseScalarIndex)
      .putAllStorageOptions(LanceRuntime.mergeStorageOptions(opts.getStorageOptions, initial))
      .addAllProjectedSchema(schema2Proto(scan.scan.readSchema().fields.toIndexedSeq).asJava)

    Option(opts.getIndexCacheBackend).foreach(common.setIndexCacheBackend)
    Option(opts.getMetadataCacheBackend).foreach(common.setMetadataCacheBackend)
    common
  }

  private def vectorPlan(
      scan: BatchScanExec,
      partitions: Seq[LanceDistributedSearchInputPartition]): Either[String, LancePlan] = {
    val first = partitions.head.getQuery
    val opts = first.getReadOptions
    if (!canOpen(opts, first.getNamespaceImpl)) {
      return Left("unsupported Lance vector search snapshot or credentials")
    }
    if (first.getLowerBound != null || first.getUpperBound != null) {
      return Left("unsupported Lance vector distance bounds")
    }
    val common = commonData(scan, scan.id.toString, opts, first.getInitialStorageOptions)
    Option(first.getFilter).foreach(common.setFilterSql)
    val vector = OperatorOuterClass.LanceVectorSearch
      .newBuilder()
      .setColumn(first.getVectorColumn)
      .addAllKey(first.getVector)
      .setK(first.getK)
      .setPrefilter(java.lang.Boolean.TRUE == first.getPrefilter)
    Option(first.getDistanceType).foreach(vector.setMetric)
    Option(first.getNprobes).foreach(n => vector.setNprobes(n.intValue()))
    Option(first.getEf).foreach(n => vector.setEf(n.intValue()))
    common.setVectorSearch(vector)

    val units = partitions.zipWithIndex.map { case (p, i) =>
      val unit = OperatorOuterClass.LanceScanPartition
        .newBuilder()
        .setPartitionIndex(i)
        .addAllFragmentIds(p.getFragmentIds)
        .addAllIndexSegments(p.getIndexSegments.asScala.map(_.toString).asJava)
      // Mixed searches may refine only the indexed tasks.
      Option(p.getQuery.getRefineFactor).foreach(n => unit.setRefineFactor(n.intValue()))
      unit.build()
    }
    Right(LancePlan(common.build(), units))
  }

  override def enabledConfig: Option[ConfigEntry[Boolean]] =
    Some(LanceScanConf.enabled)

  override def getSupportLevel(operator: LanceScanExec): SupportLevel = Compatible()

  override def convert(
      scanExec: LanceScanExec,
      builder: Operator.Builder,
      childOp: Operator*): Option[Operator] = {
    val descriptor = scanExec.lancePlan
    val lanceScan = OperatorOuterClass.LanceScan
      .newBuilder()
      .setCommon(descriptor.common)
      .build()
    val contribScan = OperatorOuterClass.ContribScan
      .newBuilder()
      .setTypeUrl(typeUrl(scanExec.originalPlan))
      .setValue(lanceScan.toByteString)

    builder.clearChildren()
    Some(builder.setContribScan(contribScan).build())
  }

  override def createExec(nativeOp: Operator, op: LanceScanExec): CometNativeExec = {
    val descriptor = op.lancePlan
    val scan = op.originalPlan
    val exec =
      CometLanceNativeScanExec(nativeOp, scan.output, scan, SerializedPlan(None), descriptor)
    scan.logicalLink.foreach(exec.setLogicalLink)
    exec
  }

  def serializePartitions(plan: LancePlan): Array[Array[Byte]] =
    plan.partitions.iterator.map { partition =>
      OperatorOuterClass.LanceScan.newBuilder().setPartition(partition).build().toByteArray
    }.toArray
}
