// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use risingwave_common::id::SourceId;
use risingwave_common::types::{Fields, Timestamptz};
use risingwave_connector::source::cdc::native::{
    CDC_FENCE_DEADLINE_KEY, CDC_FENCE_EXPIRED_KEY, CDC_FENCE_LSN_KEY, parse_fence_deadline,
};
use risingwave_frontend_macro::system_catalog;

use crate::catalog::system_catalog::SysCatalogReaderImpl;
use crate::error::Result;
use crate::handler::create_source::UPSTREAM_SOURCE_KEY;

/// The fence of every Postgres CDC source of the current database (`cdc.fence.lsn`), read from
/// the catalog. Whether a source reached its fence is told by the offset in its state table.
#[derive(Fields)]
struct RwCdcFenceStatus {
    #[primary_key]
    source_id: SourceId,
    source_name: String,
    /// The fence, `NULL` when the source is not fenced.
    fence_lsn: Option<String>,
    /// The deadline of the fence (`cdc.fence.deadline`), compared with the clock of the meta
    /// node. Kept after the fence expired.
    fence_deadline: Option<Timestamptz>,
    /// The fence that the meta node lifted because its deadline passed (`cdc.fence.expired`),
    /// until the next change of the fence. A fence of a clone cut that expired invalidates the
    /// cut.
    expired_fence_lsn: Option<String>,
}

#[system_catalog(table, "rw_catalog.rw_cdc_fence_status")]
fn read_rw_cdc_fence_status(reader: &SysCatalogReaderImpl) -> Result<Vec<RwCdcFenceStatus>> {
    let catalog_reader = reader.catalog_reader.read_guard();
    let non_empty = |value: Option<&String>| value.filter(|v| !v.trim().is_empty()).cloned();
    Ok(catalog_reader
        .iter_schemas(&reader.auth_context.database)?
        .flat_map(|schema| {
            schema
                .iter_source()
                .filter(|source| {
                    source
                        .with_properties
                        .get(UPSTREAM_SOURCE_KEY)
                        .is_some_and(|connector| connector.eq_ignore_ascii_case("postgres-cdc"))
                })
                .map(|source| RwCdcFenceStatus {
                    source_id: source.id,
                    source_name: source.name.clone(),
                    fence_lsn: non_empty(source.with_properties.get(CDC_FENCE_LSN_KEY)),
                    fence_deadline: non_empty(source.with_properties.get(CDC_FENCE_DEADLINE_KEY))
                        .and_then(|deadline| parse_fence_deadline(&deadline).ok()),
                    expired_fence_lsn: non_empty(source.with_properties.get(CDC_FENCE_EXPIRED_KEY)),
                })
                .collect::<Vec<_>>()
        })
        .collect())
}
