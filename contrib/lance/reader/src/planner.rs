// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::fmt::{self, Formatter};
use std::sync::{Arc, Mutex};

use comet::execution::{contrib_scan, jni_api};
use datafusion::arrow::{
    array::{Array, ArrayRef, AsArray, Float32Array, Int64Array, RecordBatch},
    compute::cast,
    datatypes::{DataType, UInt64Type},
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::{
    execution_plan::{Boundedness, EmissionType},
    stream::RecordBatchStreamAdapter,
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_comet_proto::spark_operator::{
    LanceScan, LanceScanCommon, LanceScanPartition, LanceVectorSearch,
};
use futures::TryStreamExt;
use lance::dataset::{builder::DatasetBuilder, scanner::Scanner, Dataset};
use lance::io::RecordBatchStream;
use lance::session::{CacheSpec, Session};
use lance_index::scalar::{
    inverted::query::{MatchQuery, Operator},
    FullTextSearchQuery,
};
use prost::Message;

// Only the most recently used dataset keeps an executor-owned session.
static LAST_SCAN: Mutex<Option<(LanceScanCommon, Arc<Session>)>> = Mutex::new(None);

fn shares_session(previous: &LanceScanCommon, next: &LanceScanCommon) -> bool {
    match (&previous.session_cache_scope, &next.session_cache_scope) {
        (Some(a), Some(b)) => {
            a == b
                && previous.dataset_uri == next.dataset_uri
                && previous.resolved_version == next.resolved_version
                && previous.storage_options == next.storage_options
                && previous.index_cache_backend == next.index_cache_backend
                && previous.metadata_cache_backend == next.metadata_cache_backend
        }
        // Older drivers did not identify a cache scope. Keep their reuse within one scan.
        _ => previous == next,
    }
}

// Match LanceRuntime: catalog backend, then executor backend, then size in bytes.
fn cache_spec(backend: Option<&str>, tier: &str) -> Result<CacheSpec> {
    let env_backend = std::env::var(format!("LANCE_{tier}_CACHE_BACKEND")).ok();
    if let Some(uri) = [backend, env_backend.as_deref()]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|uri| !uri.is_empty())
    {
        return lance::cache::build_from_uri(uri)
            .map(CacheSpec::Backend)
            .map_err(lance_error);
    }
    Ok(std::env::var(format!("LANCE_{tier}_CACHE_SIZE"))
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(CacheSpec::Default, CacheSpec::Size))
}

fn scan_session(common: &LanceScanCommon) -> Result<Arc<Session>> {
    let mut last = LAST_SCAN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((key, session)) = &*last {
        if shares_session(key, common) {
            return Ok(Arc::clone(session));
        }
    }
    let session = Arc::new(Session::with_cache_backends(
        cache_spec(common.index_cache_backend.as_deref(), "INDEX")?,
        cache_spec(common.metadata_cache_backend.as_deref(), "METADATA")?,
        Default::default(),
    ));
    if last.is_none() {
        // Comet drops outstanding tasks when it shuts down the executor runtime.
        // Capture the guard before spawning so even an unpolled task releases the cache.
        let cleanup = ClearOnShutdown;
        jni_api::get_runtime().spawn(async move {
            let _cleanup = cleanup;
            std::future::pending::<()>().await;
        });
    }
    let previous = last.replace((common.clone(), Arc::clone(&session)));
    drop(last);
    drop(previous);
    Ok(session)
}

struct ClearOnShutdown;

impl Drop for ClearOnShutdown {
    fn drop(&mut self) {
        LAST_SCAN.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

pub(super) fn plan_lance_scan(payload: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
    let scan = LanceScan::decode(payload).map_err(|e| DataFusionError::External(Box::new(e)))?;
    let common = scan
        .common
        .ok_or_else(|| DataFusionError::Plan("Missing Lance scan data".into()))?;
    let partition = scan
        .partition
        .ok_or_else(|| DataFusionError::Plan("Missing Lance partition".into()))?;
    let output_schema = contrib_scan::output_schema(&common.projected_schema)?;
    let properties = PlanProperties::new(
        EquivalenceProperties::new(output_schema),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    );
    Ok(Arc::new(LanceScanExec {
        common,
        partition,
        properties: Arc::new(properties),
    }))
}

struct LanceScanExec {
    common: LanceScanCommon,
    partition: LanceScanPartition,
    properties: Arc<PlanProperties>,
}

// Storage options may include credentials.
impl fmt::Debug for LanceScanExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceScanExec")
            .field("fragments", &self.partition.fragment_ids)
            .finish()
    }
}

impl DisplayAs for LanceScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LanceScanExec: fragments={:?}, version={}",
            self.partition.fragment_ids, self.common.resolved_version
        )
    }
}

fn lance_error(e: lance::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn vector_scanner(
    dataset: &Dataset,
    query: &LanceVectorSearch,
    partition: &LanceScanPartition,
) -> Result<Scanner> {
    let mut scanner = dataset.scan();
    scanner
        .nearest(
            &query.column,
            &Float32Array::from(query.key.clone()),
            query.k as usize,
        )
        .map_err(lance_error)?;
    if partition.index_segments.is_empty() {
        let scope = partition
            .fragment_ids
            .iter()
            .map(|id| {
                dataset
                    .get_fragment(*id as usize)
                    .map(|f| f.metadata().clone())
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!("Lance search fragment {id} missing"))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        scanner
            .with_fragments(scope)
            .use_index(false)
            .prefilter(true);
    } else {
        let segments = partition
            .index_segments
            .iter()
            .map(|s| uuid::Uuid::parse_str(s))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        scanner
            .with_index_segments(segments)
            .map_err(lance_error)?
            .prefilter(query.prefilter);
    }
    if let Some(metric) = &query.metric {
        scanner.distance_metric(metric.as_str().try_into()?);
    }
    if let Some(n) = query.nprobes {
        scanner.nprobes(n as usize);
    }
    if let Some(n) = query.ef {
        scanner.ef(n as usize);
    }
    if let Some(n) = partition.refine_factor {
        scanner.refine(n);
    }
    Ok(scanner)
}

impl ExecutionPlan for LanceScanExec {
    fn name(&self) -> &str {
        "LanceScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let common = self.common.clone();
        let partition = self.partition.clone();
        let schema = self.schema();
        let output = schema.clone();
        let batches = async_stream::try_stream! {
            let dataset = DatasetBuilder::from_uri(&common.dataset_uri)
                .with_session(scan_session(&common)?)
                .with_version(common.resolved_version as u64)
                .with_storage_options(common.storage_options)
                .load().await.map_err(lance_error)?;
            let columns: Vec<_> = schema.fields().iter().map(|f| f.name())
                .filter(|name| common.vector_search.is_none() || !matches!(name.as_str(), "_distance" | "_rowid"))
                .collect();
            let scanners: Box<dyn Iterator<Item = Result<Scanner>> + Send + '_> =
                if let Some(vector) = &common.vector_search {
                    Box::new(std::iter::once(vector_scanner(&dataset, vector, &partition)))
                } else {
                    Box::new(partition.fragment_ids.iter().map(|id| {
                        dataset.get_fragment(*id as usize).map(|f| f.scan()).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "Lance fragment {id} missing at version {}", common.resolved_version
                            ))
                        })
                    }))
                };
            for scanner in scanners {
                let mut scanner = scanner?;
                scanner.use_scalar_index(common.use_scalar_index.unwrap_or(true));
                if let Some(text) = &common.text_match {
                    let query = MatchQuery::new(text.query.clone())
                        .with_column(Some(text.column.clone()))
                        .with_boost(text.boost)
                        .with_fuzziness(text.fuzziness)
                        .with_max_expansions(text.max_expansions as usize)
                        .with_prefix_length(text.prefix_length)
                        .with_operator(if text.match_all_terms { Operator::And } else { Operator::Or });
                    scanner.full_text_search(FullTextSearchQuery::new_query(query.into())).map_err(lance_error)?;
                    scanner.prefilter(true).disable_scoring_autoprojection();
                }
                if common.vector_search.is_some() && schema.field_with_name("_rowid").is_ok() {
                    scanner.with_row_id();
                }
                scanner.project(&columns).map_err(lance_error)?;
                scanner.batch_size(common.batch_size as usize);
                if let Some(filter) = &common.filter_sql {
                    scanner.filter(filter).map_err(lance_error)?;
                }
                scanner.limit(common.limit, common.offset).map_err(lance_error)?;
                let mut stream = scanner.try_into_stream().await.map_err(lance_error)?;
                let input = stream.schema();
                let indices = schema.fields().iter()
                    .map(|field| input.index_of(field.name()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                while let Some(batch) = stream.try_next().await.map_err(lance_error)? {
                    let columns = schema.fields().iter().zip(&indices).map(|(field, &i)| {
                        let array = batch.column(i);
                        if array.data_type() == field.data_type() {
                            Ok(Arc::clone(array))
                        } else if array.data_type() == &DataType::UInt64 && field.data_type() == &DataType::Int64 {
                            // Lance Spark exposes the raw unsigned bits through Spark LongType.
                            let unsigned = array.as_primitive::<UInt64Type>();
                            Ok(Arc::new(Int64Array::new(
                                unsigned.values().inner().clone().into(),
                                unsigned.nulls().cloned(),
                            )) as ArrayRef)
                        } else {
                            cast(array, field.data_type())
                        }
                    }).collect::<std::result::Result<Vec<_>, _>>()?;
                    yield RecordBatch::try_new(schema.clone(), columns)?;
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(output, batches)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_reuse_stops_at_credential_change_or_shutdown() -> Result<()> {
        let mut scan = LanceScanCommon {
            session_cache_scope: Some("session-a:catalog".into()),
            dataset_uri: "/table".into(),
            resolved_version: 1,
            ..Default::default()
        };
        let first = scan_session(&scan)?;
        scan.scan_id = "next".into();
        scan.filter_sql = Some("id > 0".into());
        assert!(Arc::ptr_eq(&first, &scan_session(&scan)?));

        scan.storage_options
            .insert("token".into(), "rotated".into());
        let next = scan_session(&scan)?;
        assert!(!Arc::ptr_eq(&first, &next));
        jni_api::release_runtime();
        assert!(!Arc::ptr_eq(&next, &scan_session(&scan)?));
        jni_api::release_runtime();
        Ok(())
    }
}
