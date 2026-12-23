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

//! Text rendering of an [`AlterPlanDiff`], used by `EXPLAIN ALTER`.

use std::collections::BTreeSet;
use std::fmt;

use itertools::Itertools;

use super::{
    AlterPlanDiff, FragmentStatus, LowCutSource, OperatorPos, OperatorRef, StoredCopy, TableReuse,
};

impl fmt::Display for OperatorPos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "f{}", self.fragment_id)?;
        for i in &self.path {
            write!(f, "/{i}")?;
        }
        Ok(())
    }
}

/// `HashJoin@f1/0`: operator name, new fragment id, then the path from the fragment root.
impl fmt::Display for OperatorRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.pos)
    }
}

/// Mentions the whole fragments in place laid out apart from the main one, if any.
fn chained_suffix(chained_old_fragments: &[u32]) -> String {
    if chained_old_fragments.is_empty() {
        String::new()
    } else {
        format!(
            " (with fragments {} kept whole)",
            chained_old_fragments.iter().join(", ")
        )
    }
}

impl AlterPlanDiff {
    /// Renders the diff as lines of text. New fragments are named `f<id>` with their frontend
    /// local ids; fragments and tables in place are named by their global ids.
    pub fn explain_lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        let status = if !self.is_supported() {
            "refused"
        } else if self.is_unchanged() {
            "unchanged (nothing to recompute)"
        } else {
            "supported"
        };
        lines.push(format!("In-place alteration: {status}"));
        // A sink is never replaced: the refusal below says that its output changes.
        let is_sink = self
            .recomputed_operators()
            .iter()
            .any(|r| r.operator.name == "Sink");
        if self.output_changes && !is_sink {
            lines.push(
                "Output signature changes: ALTER MATERIALIZED VIEW replaces the view by a new \
                 materialized view with the same name and a new identifier"
                    .to_owned(),
            );
        }

        if !self.refusals.is_empty() {
            lines.push("Refused because:".to_owned());
            for r in &self.refusals {
                match &r.operator {
                    Some(op) => lines.push(format!("  {op}: {}", r.reason)),
                    None => lines.push(format!("  {}", r.reason)),
                }
            }
        }

        if !self.fragments.is_empty() {
            lines.push("Fragments:".to_owned());
            let root = |fragment_id| OperatorPos {
                fragment_id,
                path: vec![],
            };
            for fragment in &self.fragments {
                let id = fragment.new_fragment_id;
                let text = match &fragment.status {
                    FragmentStatus::Kept {
                        old_fragment_id,
                        chained_old_fragments,
                        absorbs_diff,
                    } if self.rebuilt_below.contains_key(&root(id)) => format!(
                        "{}{}",
                        if self.rebuilt_below[&root(id)] {
                            format!(
                                "kept as fragment {old_fragment_id}, with a copy rebuilt in the \
                                 shadow for the recomputed zone"
                            )
                        } else {
                            format!(
                                "unchanged, rebuilt in the shadow for the recomputed zone, \
                                 replaces fragment {old_fragment_id}"
                            )
                        },
                        // An operator below the zone never receives the diff.
                        if *absorbs_diff {
                            ", absorbs the diff"
                        } else {
                            ""
                        }
                    ),
                    FragmentStatus::Kept {
                        old_fragment_id,
                        chained_old_fragments,
                        absorbs_diff,
                    } => format!(
                        "kept as fragment {old_fragment_id}{}{}",
                        chained_suffix(chained_old_fragments),
                        if *absorbs_diff {
                            ", absorbs the diff"
                        } else {
                            ""
                        }
                    ),
                    FragmentStatus::Recomputed { replaces } => match replaces {
                        Some(old) => format!("recomputed, replaces fragment {old}"),
                        None => "recomputed, new".to_owned(),
                    },
                    FragmentStatus::Split {
                        old_fragment_id,
                        chained_old_fragments,
                        absorbs_diff,
                    } => format!(
                        "split{}: part recomputed, part kept{}{}",
                        old_fragment_id
                            .map(|o| format!(" from fragment {o}"))
                            .unwrap_or_default(),
                        chained_suffix(chained_old_fragments),
                        if *absorbs_diff {
                            ", absorbs the diff"
                        } else {
                            ""
                        }
                    ),
                };
                lines.push(format!("  f{id}: {text}"));
            }
        }
        if !self.replaced_fragments.is_empty() && !self.recomputed.is_empty() {
            // Those rebuilt below the zone, that nothing kept reads, are replaced too.
            let rebuilt = self.fragments.iter().filter_map(|f| match &f.status {
                FragmentStatus::Kept {
                    old_fragment_id,
                    chained_old_fragments,
                    ..
                } if self.rebuilt_below.get(&OperatorPos {
                    fragment_id: f.new_fragment_id,
                    path: vec![],
                }) == Some(&false) =>
                {
                    Some(std::iter::once(*old_fragment_id).chain(chained_old_fragments.clone()))
                }
                _ => None,
            });
            let replaced: BTreeSet<u32> = rebuilt
                .flatten()
                .chain(self.replaced_fragments.iter().copied())
                .collect();
            lines.push(format!(
                "Fragments in place replaced: {}",
                replaced.iter().join(", ")
            ));
        }

        if !self.recomputed.is_empty() {
            lines.push("Recomputed zone:".to_owned());
            for r in &self.recomputed {
                lines.push(format!("  {}: {}", r.operator, r.reason));
            }
        }

        if !self.low_cuts.is_empty() {
            lines.push("Low cuts:".to_owned());
            for cut in &self.low_cuts {
                let at = match cut.input {
                    Some(i) => format!("{} input {i}", cut.consumer),
                    None => cut.consumer.to_string(),
                };
                let source = match &cut.source {
                    LowCutSource::UpstreamTable { table_id } => {
                        format!("backfills table {table_id}")
                    }
                    // Reading an internal table in place needs a change log on it: the shadow
                    // rebuilds the operators below the cut instead.
                    LowCutSource::ProducerState { old_table_id, role } => format!(
                        "rebuilds its input from the scans (stored in producer state table \
                         {old_table_id}, {role})"
                    ),
                    LowCutSource::ConsumerOldState { old_table_id, role } => format!(
                        "rebuilds its input from the scans (stored in old consumer state table \
                         {old_table_id}, {role})"
                    ),
                };
                lines.push(format!("  {at} {source}"));
            }
        }

        if !self.high_cuts.is_empty() {
            lines.push("High cuts:".to_owned());
            for cut in &self.high_cuts {
                let copy = match &cut.stored_copy {
                    StoredCopy::ConsumerState { old_table_id, role } => {
                        format!("consumer state table {old_table_id} ({role})")
                    }
                    StoredCopy::ProducerState { old_table_id, role } => {
                        format!("producer state table {old_table_id} ({role})")
                    }
                    StoredCopy::Recomputed { upstream_table_id } => format!(
                        "the old expressions, both versions computed from a scan of the whole \
                         upstream table {upstream_table_id} during the switch-over, while the \
                         barriers of the database wait"
                    ),
                };
                lines.push(format!(
                    "  {} input {} from {}: diff against {copy}",
                    cut.consumer, cut.input, cut.producer
                ));
            }
        }

        if !self.no_shuffle_insertions.is_empty() {
            lines.push("NoShuffle insertions:".to_owned());
            for i in &self.no_shuffle_insertions {
                let pos = OperatorPos {
                    fragment_id: i.fragment_id,
                    path: i.consumer_path.clone(),
                };
                lines.push(format!("  below {pos} input {}", i.input));
            }
        }

        if !self.reused_tables.is_empty() && !self.recomputed.is_empty() {
            lines.push("State tables of unchanged operators:".to_owned());
            for t in &self.reused_tables {
                let how = match (t.reuse, self.rebuilt_below.get(&t.operator.pos)) {
                    (TableReuse::InPlace, None) => "kept in place",
                    (TableReuse::InPlace, Some(true)) => {
                        "kept in place, with a copy rebuilt in the shadow"
                    }
                    (TableReuse::InPlace, Some(false)) => "replaced, rebuilt in the shadow",
                    (TableReuse::CopyIntoShadow, _) => "replaced, recomputed in the shadow",
                };
                lines.push(format!(
                    "  {} {}: table {} {how}",
                    t.operator, t.role, t.old_table_id
                ));
            }
        }

        if !self.temporal_filters.is_empty() {
            lines.push("Temporal filters recomputed with the barrier time:".to_owned());
            for op in &self.temporal_filters {
                lines.push(format!(
                    "  {op}: now() is the time of the barriers, shared by the shadow and the job \
                     in place"
                ));
            }
        }

        if !self.warnings.is_empty() {
            lines.push("Warnings:".to_owned());
            for w in &self.warnings {
                lines.push(format!("  {w}"));
            }
        }
        lines
    }
}
