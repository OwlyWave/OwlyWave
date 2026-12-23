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

//! Matching, propagation and cuts (sections 5.1 and 5.2 of the design).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use risingwave_pb::stream_plan::StreamScanType;
use risingwave_pb::stream_plan::stream_node::NodeBody;

use super::canonical::{
    TEMPORAL_FILTER_LEFT_ROLE, has_non_deterministic_function, is_now_of_barrier_time,
    is_temporal_filter, is_time_dependent, stored_input_role, stored_output_role,
};
use super::graph::{EdgeSig, OpIdx, PlanGraph};
use super::recompute::recompute_input;
use super::{
    AlterPlanDiff, FragmentDiff, FragmentStatus, HighCut, LowCut, LowCutSource, NoShuffleInsertion,
    OperatorRef, RecomputedOperator, Refusal, ReusedTable, StoredCopy, TableReuse,
};
use crate::util::iter_util::ZipEqFast;

/// Match status of an operator of the new plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    /// Same operator with the same input subtree as this operator in place: same output.
    Unchanged(OpIdx),
    /// Same operator as this one in place, but some input subtree differs.
    Same(OpIdx),
    /// The operator differs from the one at its position in place, or has no counterpart.
    Changed(Option<OpIdx>),
}

impl Status {
    fn counterpart(self) -> Option<OpIdx> {
        match self {
            Status::Unchanged(o) | Status::Same(o) => Some(o),
            Status::Changed(o) => o,
        }
    }

    fn is_unchanged(self) -> bool {
        matches!(self, Status::Unchanged(_))
    }
}

/// Returns the operators of `graph` in an order where inputs come before their consumers.
fn bottom_up_order(graph: &PlanGraph) -> Vec<OpIdx> {
    let mut order = Vec::with_capacity(graph.ops.len());
    let mut visited = vec![false; graph.ops.len()];
    for start in 0..graph.ops.len() {
        if visited[start] {
            continue;
        }
        // Iterative post-order traversal.
        let mut stack = vec![(start, 0usize)];
        visited[start] = true;
        while let Some((op, next)) = stack.pop() {
            if let Some(input) = graph.ops[op].inputs.get(next) {
                stack.push((op, next + 1));
                if !visited[input.from] {
                    visited[input.from] = true;
                    stack.push((input.from, 0));
                }
            } else {
                order.push(op);
            }
        }
    }
    order
}

/// Interns the deep fingerprints of operators: two operators get the same class when they
/// have the same canonical encoding and their inputs, in order, have the same edge signatures
/// and classes.
/// Deep fingerprint: canonical encoding, then the edge signature and class of each input.
type ClassKey = (Vec<u8>, Vec<(EdgeSig, usize)>);

#[derive(Default)]
struct Interner {
    classes: HashMap<ClassKey, usize>,
    opaque: usize,
}

impl Interner {
    fn classes(&mut self, graph: &PlanGraph, order: &[OpIdx]) -> Vec<usize> {
        let mut classes = vec![usize::MAX; graph.ops.len()];
        for &op in order {
            let operator = &graph.ops[op];
            let mut local = operator.local.clone();
            if operator.opaque {
                // Never equal to anything else.
                self.opaque += 1;
                local = format!("opaque#{}", self.opaque).into_bytes();
            }
            let inputs = operator
                .inputs
                .iter()
                .map(|i| (i.edge.clone(), classes[i.from]))
                .collect();
            let next = self.classes.len();
            classes[op] = *self.classes.entry((local, inputs)).or_insert(next);
        }
        classes
    }
}

struct Ctx<'a> {
    old: &'a PlanGraph,
    new: &'a PlanGraph,
    /// Bottom-up order of the new operators.
    order: Vec<OpIdx>,
    status: Vec<Status>,
    /// Recomputed: the output of the operator changes.
    rec: Vec<bool>,
    /// Unchanged, but rebuilt in the shadow because a recomputed operator needs its output in
    /// full and that output is not stored.
    dup: Vec<bool>,
    /// Kept, and receives a diff from below.
    absorbing: Vec<bool>,
    reason: Vec<Option<String>>,
}

pub(super) fn compute(old: &PlanGraph, new: &PlanGraph) -> AlterPlanDiff {
    compute_with_fragment_pairs(old, new, &[])
}

/// [`compute`], with fragments known to be in the same place on both sides: the top-down
/// pairing starts from their roots too, not only from the root of the job. This pairs the
/// fragments that the root does not reach (other sinks of the job) when their operators are
/// ambiguous bottom-up.
pub(super) fn compute_with_fragment_pairs(
    old: &PlanGraph,
    new: &PlanGraph,
    fragment_pairs: &[(u32, u32)],
) -> AlterPlanDiff {
    let seeds: Vec<(OpIdx, OpIdx)> = fragment_pairs
        .iter()
        .filter_map(|(n, o)| Some((*new.fragment_roots.get(n)?, *old.fragment_roots.get(o)?)))
        .collect();
    let mut ctx = Ctx::new(old, new, &seeds);
    ctx.propagate();
    ctx.into_diff()
}

impl<'a> Ctx<'a> {
    fn new(old: &'a PlanGraph, new: &'a PlanGraph, seeds: &[(OpIdx, OpIdx)]) -> Self {
        let old_order = bottom_up_order(old);
        let order = bottom_up_order(new);
        let mut interner = Interner::default();
        let old_classes = interner.classes(old, &old_order);
        let new_classes = interner.classes(new, &order);

        // Bottom-up matching: an operator is unchanged when its class appears exactly once on
        // each side. In case of ambiguity, do not match.
        let mut old_by_class: HashMap<usize, Vec<OpIdx>> = HashMap::new();
        for (op, class) in old_classes.iter().enumerate() {
            old_by_class.entry(*class).or_default().push(op);
        }
        let mut new_count: HashMap<usize, usize> = HashMap::new();
        for class in &new_classes {
            *new_count.entry(*class).or_default() += 1;
        }
        let unchanged = |op: OpIdx| -> Option<OpIdx> {
            let class = new_classes[op];
            match old_by_class.get(&class).map(|v| v.as_slice()) {
                Some([o]) if new_count[&class] == 1 => Some(*o),
                _ => None,
            }
        };

        // Top-down pairing by position, from the roots.
        let mut paired: HashMap<OpIdx, OpIdx> = HashMap::new();
        let mut old_paired: HashMap<OpIdx, OpIdx> = HashMap::new();
        let mut conflicts = HashSet::new();
        let mut queue = VecDeque::from([(new.root, old.root)]);
        queue.extend(seeds.iter().copied());
        while let Some((n, o)) = queue.pop_front() {
            if conflicts.contains(&n) {
                continue;
            }
            match paired.get(&n) {
                Some(&o2) if o2 == o => continue,
                Some(_) => {
                    conflicts.insert(n);
                    continue;
                }
                None => {}
            }
            if old_paired.get(&o).is_some_and(|&n2| n2 != n) {
                conflicts.insert(n);
                continue;
            }
            paired.insert(n, o);
            old_paired.insert(o, n);
            let (ni, oi) = (&new.ops[n].inputs, &old.ops[o].inputs);
            if ni.len() == oi.len() {
                queue.extend(ni.iter().zip_eq_fast(oi).map(|(a, b)| (a.from, b.from)));
            }
        }
        for n in &conflicts {
            paired.remove(n);
        }

        let mut status: Vec<Status> = (0..new.ops.len())
            .map(|n| {
                if let Some(o) = unchanged(n) {
                    return Status::Unchanged(o);
                }
                match paired.get(&n) {
                    Some(&o) => {
                        let (a, b) = (&new.ops[n], &old.ops[o]);
                        if !a.opaque
                            && !b.opaque
                            && a.local == b.local
                            && a.inputs.len() == b.inputs.len()
                        {
                            Status::Same(o)
                        } else {
                            Status::Changed(Some(o))
                        }
                    }
                    None => Status::Changed(None),
                }
            })
            .collect();

        // An operator that is the same as in place and whose inputs are all unchanged, through
        // the same edges, is unchanged too. It was not matched bottom-up only because of an
        // ambiguity below it, which the top-down pairing resolved.
        for &n in &order {
            if let Status::Same(o) = status[n] {
                let all_unchanged = new.ops[n]
                    .inputs
                    .iter()
                    .zip_eq_fast(&old.ops[o].inputs)
                    .all(|(a, b)| {
                        matches!(status[a.from], Status::Unchanged(x) if x == b.from)
                            && a.edge == b.edge
                    });
                if all_unchanged {
                    status[n] = Status::Unchanged(o);
                }
            }
        }

        let len = new.ops.len();
        let mut ctx = Self {
            old,
            new,
            order,
            status,
            rec: vec![false; len],
            dup: vec![false; len],
            absorbing: vec![false; len],
            reason: vec![None; len],
        };
        for n in 0..len {
            if let Status::Changed(o) = ctx.status[n] {
                let reason = match o {
                    Some(_) => "operator changed",
                    None => "new operator",
                };
                ctx.mark_rec(n, reason.to_owned());
            }
        }
        ctx
    }

    fn mark_rec(&mut self, n: OpIdx, reason: String) {
        self.rec[n] = true;
        self.dup[n] = false;
        self.absorbing[n] = false;
        if self.reason[n].is_none() {
            self.reason[n] = Some(reason);
        }
    }

    fn in_zone(&self, n: OpIdx) -> bool {
        self.rec[n] || self.dup[n]
    }

    fn op_ref(&self, n: OpIdx) -> OperatorRef {
        let op = &self.new.ops[n];
        OperatorRef {
            pos: op.pos.clone(),
            name: op.name.clone(),
        }
    }

    /// Fixed point of the upward and downward propagation.
    fn propagate(&mut self) {
        loop {
            let mut changed = false;

            // Upward: a kept operator fed by a recomputed one needs a high cut on that edge,
            // otherwise it is recomputed too.
            for k in 0..self.order.len() {
                let n = self.order[k];
                self.absorbing[n] = false;
                if self.rec[n] || self.status[n].is_unchanged() {
                    continue;
                }
                let Status::Same(o) = self.status[n] else {
                    unreachable!("changed operators are recomputed from the start")
                };
                let mut absorbs = false;
                let mut recompute = None;
                for (i, input) in self.new.ops[n].inputs.iter().enumerate() {
                    let y = input.from;
                    if self.status[y].is_unchanged() {
                        if input.edge != self.old.ops[o].inputs[i].edge {
                            recompute = Some(format!("input {i}: edge signature changed"));
                            break;
                        }
                    } else if self.rec[y] {
                        if let Err(reason) = self.high_cut(n, i) {
                            recompute = Some(reason);
                            break;
                        }
                        absorbs = true;
                    } else {
                        absorbs = true;
                    }
                }
                if let Some(reason) = recompute {
                    self.mark_rec(n, reason);
                    changed = true;
                } else {
                    self.absorbing[n] = absorbs;
                }
            }

            // Downward: every input of the zone must be readable in full.
            for k in (0..self.order.len()).rev() {
                let n = self.order[k];
                if !self.in_zone(n) {
                    continue;
                }
                for i in 0..self.new.ops[n].inputs.len() {
                    let y = self.new.ops[n].inputs[i].from;
                    if self.in_zone(y) {
                        continue;
                    }
                    if !self.status[y].is_unchanged() {
                        // A kept operator that absorbs a diff: its new output only exists
                        // after the switch-over, so the zone must include it.
                        let reason = format!("needed in full by {}", self.op_ref(n));
                        self.mark_rec(y, reason);
                        changed = true;
                    } else if self.low_cut(n, i).is_none() {
                        self.dup[y] = true;
                        if self.reason[y].is_none() {
                            self.reason[y] = Some(format!(
                                "unchanged, rebuilt for {} (output not stored)",
                                self.op_ref(n)
                            ));
                        }
                        changed = true;
                    }
                }
            }

            if !changed {
                break;
            }
        }
    }

    /// Checks whether the edge `input` of the kept operator `n`, produced by a recomputed
    /// operator, can be a high cut.
    fn high_cut(&self, n: OpIdx, input: usize) -> Result<HighCut, String> {
        let Status::Same(o) = self.status[n] else {
            return Err("operator changed".to_owned());
        };
        let (new_op, old_op) = (&self.new.ops[n], &self.old.ops[o]);
        if is_temporal_filter(&new_op.node) {
            // Its left table forgets the rows below the watermark of the bound: a diff on the
            // left input would hit rows it no longer knows, and a lower bound on the right input
            // could not bring back the rows already forgotten. It is recomputed instead.
            return Err(
                "temporal filter: it cannot absorb a diff, it is recomputed with the barrier time"
                    .to_owned(),
            );
        }
        let new_edge = &new_op.inputs[input].edge;
        if *new_edge != old_op.inputs[input].edge {
            return Err(format!("input {input}: edge signature changed"));
        }
        if new_edge.is_append_only() {
            return Err(format!(
                "input {input}: append-only stream cannot receive a diff"
            ));
        }
        let y = new_op.inputs[input].from;

        // The consumer stores this input in full.
        if let Some(role) = stored_input_role(&new_op.name, input)
            && let Some(old_table) = old_op.table(role)
            && !old_table.cleaned
            && let Some(new_table) = new_op.table(role)
        {
            return Ok(HighCut {
                consumer: self.op_ref(n),
                consumer_in_place: old_op.pos.clone(),
                input: input as u32,
                producer: self.op_ref(y),
                stored_copy: StoredCopy::ConsumerState {
                    old_table_id: old_table.id,
                    role: role.to_owned(),
                },
                staging_format: new_table.table.clone(),
                recompute: None,
            });
        }

        // The producer stores its whole output, with an unchanged format.
        let producer = &self.new.ops[y];
        if let Some(oy) = self.status[y].counterpart()
            && old_op.inputs[input].from == oy
            && let Some(role) = stored_output_role(&producer.node)
            && stored_output_role(&self.old.ops[oy].node) == Some(role)
            && let Some(old_table) = self.old.ops[oy].table(role)
            && let Some(new_table) = producer.table(role)
            && !old_table.cleaned
            && old_table.format == new_table.format
        {
            return Ok(HighCut {
                consumer: self.op_ref(n),
                consumer_in_place: old_op.pos.clone(),
                input: input as u32,
                producer: self.op_ref(y),
                stored_copy: StoredCopy::ProducerState {
                    old_table_id: old_table.id,
                    role: role.to_owned(),
                },
                staging_format: new_table.table.clone(),
                recompute: None,
            });
        }

        // A sink without a stored copy of its input: both versions are computed from the
        // upstream table, if only projections and filters separate them.
        if matches!(new_op.node.node_body, Some(NodeBody::Sink(_))) {
            let (staging_format, recompute) =
                recompute_input(self.old, old_op.inputs[input].from, self.new, y)
                    .map_err(|reason| format!("input {input}: stream not stored, and {reason}"))?;
            return Ok(HighCut {
                consumer: self.op_ref(n),
                consumer_in_place: old_op.pos.clone(),
                input: input as u32,
                producer: self.op_ref(y),
                stored_copy: StoredCopy::Recomputed {
                    upstream_table_id: recompute
                        .table_desc
                        .as_ref()
                        .map(|t| t.table_id.as_raw_id())
                        .unwrap_or_default(),
                },
                staging_format,
                recompute: Some(recompute),
            });
        }

        Err(format!("input {input}: stream not stored"))
    }

    /// Returns the stored copy from which the zone operator `n` can read its unchanged input
    /// `input`, if any. A scan is never cut below: it is rebuilt and backfills from its table.
    fn low_cut(&self, n: OpIdx, input: usize) -> Option<LowCut> {
        let new_op = &self.new.ops[n];
        let y = new_op.inputs[input].from;
        let producer = &self.new.ops[y];
        let Status::Unchanged(oy) = self.status[y] else {
            return None;
        };
        if matches!(producer.node.node_body, Some(NodeBody::StreamScan(_))) {
            return None;
        }

        // The old consumer at the same position stored this input.
        if let Some(o) = self.status[n].counterpart() {
            let old_op = &self.old.ops[o];
            if old_op.name == new_op.name
                && old_op.inputs.len() == new_op.inputs.len()
                && old_op.inputs[input].from == oy
                && old_op.inputs[input].edge == new_op.inputs[input].edge
                && let Some(role) = stored_input_role(&old_op.name, input)
                && let Some(old_table) = old_op.table(role)
                && !old_table.cleaned
            {
                return Some(LowCut {
                    consumer: self.op_ref(n),
                    input: Some(input as u32),
                    source: LowCutSource::ConsumerOldState {
                        old_table_id: old_table.id,
                        role: role.to_owned(),
                    },
                });
            }
        }

        // The unchanged producer stores its whole output.
        if let Some(role) = stored_output_role(&producer.node)
            && let Some(old_table) = self.old.ops[oy].table(role)
            && !old_table.cleaned
        {
            return Some(LowCut {
                consumer: self.op_ref(n),
                input: Some(input as u32),
                source: LowCutSource::ProducerState {
                    old_table_id: old_table.id,
                    role: role.to_owned(),
                },
            });
        }
        None
    }

    fn into_diff(self) -> AlterPlanDiff {
        let mut diff = AlterPlanDiff::default();
        let new = self.new;
        let old = self.old;

        // Recomputed zone, low cuts and refusals on the zone.
        for &n in &self.order {
            if !self.in_zone(n) {
                continue;
            }
            let op = &new.ops[n];
            diff.recomputed.push(RecomputedOperator {
                operator: self.op_ref(n),
                reason: self.reason[n].clone().unwrap_or_default(),
            });
            if let Some(reason) = zone_refusal(new, n) {
                diff.refusals.push(Refusal {
                    operator: Some(self.op_ref(n)),
                    reason,
                });
            } else if is_temporal_filter(&op.node) {
                diff.temporal_filters.push(self.op_ref(n));
            }
            if has_non_deterministic_function(&op.node) {
                diff.warnings.push(format!(
                    "{} evaluates a non-deterministic function: the diff will include \
                     differences due to the recomputation alone",
                    self.op_ref(n)
                ));
            }
            if let Some(NodeBody::StreamScan(scan)) = op.node.node_body.as_ref() {
                diff.low_cuts.push(LowCut {
                    consumer: self.op_ref(n),
                    input: None,
                    source: LowCutSource::UpstreamTable {
                        table_id: scan.table_id.as_raw_id(),
                    },
                });
            }
            for (i, input) in op.inputs.iter().enumerate() {
                if self.in_zone(input.from) {
                    continue;
                }
                match self.low_cut(n, i) {
                    Some(cut) => diff.low_cuts.push(cut),
                    None => diff.refusals.push(Refusal {
                        operator: Some(self.op_ref(n)),
                        reason: format!("input {i} cannot be read in full"),
                    }),
                }
            }
        }

        // The output of the job.
        if self.in_zone(new.root) {
            diff.output_changes = true;
            diff.refusals.push(Refusal {
                operator: Some(self.op_ref(new.root)),
                reason: format!(
                    "the output of the job changes ({}): the job cannot keep its identifier",
                    self.reason[new.root].clone().unwrap_or_default()
                ),
            });
        }

        // High cuts and refusals on the operators that absorb a diff.
        for &n in &self.order {
            if self.in_zone(n) || self.status[n].is_unchanged() {
                continue;
            }
            let op = &new.ops[n];
            for (i, input) in op.inputs.iter().enumerate() {
                if self.rec[input.from] {
                    match self.high_cut(n, i) {
                        Ok(cut) => diff.high_cuts.push(cut),
                        Err(reason) => diff.refusals.push(Refusal {
                            operator: Some(self.op_ref(n)),
                            reason,
                        }),
                    }
                }
            }
            if self.absorbing[n] {
                if is_time_dependent(&op.node) || op.tables.iter().any(|t| t.cleaned) {
                    diff.refusals.push(Refusal {
                        operator: Some(self.op_ref(n)),
                        reason: "receives a diff but cleans its state by watermark or TTL: \
                                 corrections below the watermark would be lost"
                            .to_owned(),
                    });
                }
                if op.output_kind()
                    == risingwave_pb::stream_plan::stream_node::StreamKind::AppendOnly as i32
                {
                    diff.refusals.push(Refusal {
                        operator: Some(self.op_ref(n)),
                        reason: "receives a diff but its output is append-only".to_owned(),
                    });
                }
            }
        }

        // `NoShuffle` insertions where a cut falls between chained operators.
        for (n, op) in new.ops.iter().enumerate() {
            for (i, input) in op.inputs.iter().enumerate() {
                if input.chained && self.in_zone(n) != self.in_zone(input.from) {
                    diff.no_shuffle_insertions.push(NoShuffleInsertion {
                        fragment_id: op.pos.fragment_id,
                        consumer_path: op.pos.path.clone(),
                        input: i as u32,
                    });
                }
            }
        }
        diff.no_shuffle_insertions.sort();

        // The unchanged operators below the zone, rebuilt in the shadow, and those among them that
        // a kept operator still reads in place.
        let mut below = HashSet::new();
        let mut stack: Vec<OpIdx> = (0..new.ops.len()).filter(|&n| self.in_zone(n)).collect();
        while let Some(n) = stack.pop() {
            for input in &new.ops[n].inputs {
                if !self.in_zone(input.from) && below.insert(input.from) {
                    stack.push(input.from);
                }
            }
        }
        let mut read_in_place = HashSet::new();
        let mut stack: Vec<OpIdx> = (0..new.ops.len())
            .filter(|&n| !self.in_zone(n) && !below.contains(&n))
            .collect();
        while let Some(n) = stack.pop() {
            for input in &new.ops[n].inputs {
                if below.contains(&input.from) && read_in_place.insert(input.from) {
                    stack.push(input.from);
                }
            }
        }
        diff.rebuilt_below = below
            .iter()
            .map(|&n| (new.ops[n].pos.clone(), read_in_place.contains(&n)))
            .collect();

        // Reused state tables.
        for &n in &self.order {
            let op = &new.ops[n];
            let Some(o) = self.status[n].counterpart() else {
                continue;
            };
            let old_op = &old.ops[o];
            if !self.in_zone(n) {
                for table in &op.tables {
                    if let Some(old_table) = old_op.table(&table.role)
                        && old_table.format == table.format
                    {
                        diff.reused_tables.push(ReusedTable {
                            operator: self.op_ref(n),
                            role: table.role.clone(),
                            new_table_id: table.id,
                            old_table_id: old_table.id,
                            reuse: TableReuse::InPlace,
                        });
                    }
                }
            } else if self.rec[n]
                && old_op.name == op.name
                && old_op.inputs.len() == op.inputs.len()
            {
                for (i, input) in op.inputs.iter().enumerate() {
                    if let Status::Unchanged(oy) = self.status[input.from]
                        && old_op.inputs[i].from == oy
                        && old_op.inputs[i].edge == input.edge
                        && let Some(role) = stored_input_role(&op.name, i)
                        && let Some(table) = op.table(role)
                        && let Some(old_table) = old_op.table(role)
                        && !old_table.cleaned
                        && old_table.format == table.format
                    {
                        diff.reused_tables.push(ReusedTable {
                            operator: self.op_ref(n),
                            role: role.to_owned(),
                            new_table_id: table.id,
                            old_table_id: old_table.id,
                            reuse: TableReuse::CopyIntoShadow,
                        });
                    }
                }
            }
        }

        // Fragments.
        let mut ops_by_fragment: BTreeMap<u32, Vec<OpIdx>> = BTreeMap::new();
        for (n, op) in new.ops.iter().enumerate() {
            ops_by_fragment
                .entry(op.pos.fragment_id)
                .or_default()
                .push(n);
        }
        let mut old_ops_by_fragment: BTreeMap<u32, Vec<OpIdx>> = BTreeMap::new();
        for (o, op) in old.ops.iter().enumerate() {
            old_ops_by_fragment
                .entry(op.pos.fragment_id)
                .or_default()
                .push(o);
        }
        // The new fragment of the kept operators in place, by operator in place.
        let mut kept_in: HashMap<OpIdx, u32> = HashMap::new();
        for (n, op) in new.ops.iter().enumerate() {
            if !self.in_zone(n)
                && let Some(o) = self.status[n].counterpart()
            {
                kept_in.insert(o, op.pos.fragment_id);
            }
        }
        let mut kept_old = BTreeSet::new();
        for (&fragment_id, ops) in &ops_by_fragment {
            let kept: Vec<_> = ops.iter().copied().filter(|&n| !self.in_zone(n)).collect();
            let absorbs_diff = kept.iter().any(|&n| self.absorbing[n]);
            let kept_old_fragments: BTreeSet<u32> = kept
                .iter()
                .filter_map(|&n| self.status[n].counterpart())
                .map(|o| old.ops[o].pos.fragment_id)
                .collect();
            // The fragments in place whose operators are all kept in this new fragment ("whole"),
            // and the others, whose operators are only partly kept here. A new fragment covers
            // several whole fragments in place when an earlier switch-over replaced a chain of
            // its operators by an exchange (`CHAIN_MERGE_IDENTITY`): the fingerprints match such
            // an exchange with the chain of the plan, so the layouts are equivalent.
            let (whole, partial): (Vec<u32>, Vec<u32>) =
                kept_old_fragments.iter().copied().partition(|f| {
                    old_ops_by_fragment[f]
                        .iter()
                        .all(|o| kept_in.get(o) == Some(&fragment_id))
                });
            let status = if kept.len() == ops.len() {
                let root = new.fragment_roots[&fragment_id];
                let root_fragment = self.status[root]
                    .counterpart()
                    .map(|o| old.ops[o].pos.fragment_id);
                match (&partial[..], root_fragment) {
                    ([], Some(old_fragment_id)) if whole.contains(&old_fragment_id) => {
                        kept_old.extend(whole.iter().copied());
                        FragmentStatus::Kept {
                            old_fragment_id,
                            chained_old_fragments: whole
                                .iter()
                                .copied()
                                .filter(|&f| f != old_fragment_id)
                                .collect(),
                            absorbs_diff,
                        }
                    }
                    // The kept part of a fragment in place that is split by an exchange.
                    ([old_fragment_id], _) => {
                        kept_old.extend(whole.iter().copied());
                        FragmentStatus::Split {
                            old_fragment_id: Some(*old_fragment_id),
                            chained_old_fragments: whole.clone(),
                            absorbs_diff,
                        }
                    }
                    // Nothing to recompute: the plan is the plan in place, laid out in more
                    // fragments.
                    _ if diff.recomputed.is_empty() && root_fragment.is_some() => {
                        let old_fragment_id = root_fragment.unwrap();
                        kept_old.extend(kept_old_fragments.iter().copied());
                        FragmentStatus::Kept {
                            old_fragment_id,
                            chained_old_fragments: kept_old_fragments
                                .iter()
                                .copied()
                                .filter(|&f| f != old_fragment_id)
                                .collect(),
                            absorbs_diff,
                        }
                    }
                    _ => {
                        diff.refusals.push(Refusal {
                            operator: None,
                            reason: format!(
                                "the operators kept in new fragment {fragment_id} are not laid \
                                 out as one fragment in place"
                            ),
                        });
                        FragmentStatus::Split {
                            old_fragment_id: partial.first().copied(),
                            chained_old_fragments: whole.clone(),
                            absorbs_diff,
                        }
                    }
                }
            } else if kept.is_empty() {
                let root = new.fragment_roots[&fragment_id];
                FragmentStatus::Recomputed {
                    replaces: self.status[root]
                        .counterpart()
                        .map(|o| old.ops[o].pos.fragment_id),
                }
            } else {
                if partial.len() > 1 {
                    diff.refusals.push(Refusal {
                        operator: None,
                        reason: format!(
                            "the operators kept in new fragment {fragment_id} come from several \
                             fragments in place"
                        ),
                    });
                }
                kept_old.extend(whole.iter().copied());
                FragmentStatus::Split {
                    old_fragment_id: partial.first().copied(),
                    chained_old_fragments: whole,
                    absorbs_diff,
                }
            };
            diff.fragments.push(FragmentDiff {
                new_fragment_id: fragment_id,
                status,
            });
        }
        diff.replaced_fragments = old
            .fragment_roots
            .keys()
            .copied()
            .filter(|f| !kept_old.contains(f))
            .collect();

        // A recomputed zone is empty only if the plan is unchanged, so the remaining lists are
        // consistent: no cut without a zone.
        debug_assert!(!diff.recomputed.is_empty() || diff.high_cuts.is_empty());
        dedup_refusals(&mut diff.refusals);
        diff
    }
}

/// Returns why the operator `n` of `graph` cannot be recomputed in the shadow, if it cannot
/// (section 9.2).
pub(super) fn zone_refusal(graph: &PlanGraph, n: OpIdx) -> Option<String> {
    let op = &graph.ops[n];
    if op.opaque {
        return Some("reads an input of another job that cannot be identified".to_owned());
    }
    match op.node.node_body.as_ref() {
        Some(
            NodeBody::Source(_)
            | NodeBody::SourceBackfill(_)
            | NodeBody::StreamCdcScan(_)
            | NodeBody::StreamFsFetch(_),
        ) => {
            return Some(
                "low cut impossible: reads a source whose history cannot be read again".to_owned(),
            );
        }
        Some(NodeBody::StreamScan(scan))
            if scan.stream_scan_type() == StreamScanType::UpstreamOnly =>
        {
            return Some("scan without backfill cannot be recomputed".to_owned());
        }
        _ => {}
    }
    // Decision of 2026-12-16: `now()` in streaming is the barrier time. The shadow receives the
    // same barriers as the job in place and recomputes from a complete input, so a temporal
    // filter evaluates the same bound in both at the switch epoch, and the rows the job in place
    // has forgotten are outside the window in both.
    if is_now_of_barrier_time(&op.node) {
        return (!now_drives_temporal_filters_only(graph, n)).then(|| {
            "now() feeds an operator other than a temporal filter: the recomputation would not \
             see the same history"
                .to_owned()
        });
    }
    if is_temporal_filter(&op.node) {
        if !bound_from_now(graph, n) {
            return Some(
                "dynamic filter cleaned by a watermark that does not come from now(): the \
                 recomputation would not see the same history"
                    .to_owned(),
            );
        }
        return op
            .tables
            .iter()
            .any(|t| t.cleaned && t.role != TEMPORAL_FILTER_LEFT_ROLE)
            .then(|| "temporal filter with a state table cleaned by TTL".to_owned());
    }
    if is_time_dependent(&op.node) || op.tables.iter().any(|t| t.cleaned) {
        return Some(
            "recomputed operator cleans its state by watermark, TTL or temporal filter: the \
             recomputation would not see the same history"
                .to_owned(),
        );
    }
    None
}

/// Whether the right input (the bound) of the dynamic filter `n` is computed from a `Now` of the
/// barrier time through projections only.
fn bound_from_now(graph: &PlanGraph, n: OpIdx) -> bool {
    let Some(mut cur) = graph.ops[n].inputs.get(1).map(|i| i.from) else {
        return false;
    };
    loop {
        let op = &graph.ops[cur];
        if is_now_of_barrier_time(&op.node) {
            return true;
        }
        match (op.node.node_body.as_ref(), op.inputs.as_slice()) {
            (Some(NodeBody::Project(_)), [input]) => cur = input.from,
            _ => return false,
        }
    }
}

/// Whether every consumer of the `Now` operator `n`, through projections, is the bound of a
/// temporal filter.
fn now_drives_temporal_filters_only(graph: &PlanGraph, n: OpIdx) -> bool {
    let mut stack = vec![n];
    let mut seen = HashSet::from([n]);
    while let Some(cur) = stack.pop() {
        for &c in &graph.ops[cur].consumers {
            let consumer = &graph.ops[c];
            match consumer.node.node_body.as_ref() {
                Some(NodeBody::Project(_)) => {
                    if seen.insert(c) {
                        stack.push(c);
                    }
                }
                Some(NodeBody::DynamicFilter(_)) => {
                    let only_bound = consumer
                        .inputs
                        .iter()
                        .enumerate()
                        .all(|(i, input)| (input.from == cur) == (i == 1));
                    if !only_bound || !is_temporal_filter(&consumer.node) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
    }
    true
}

fn dedup_refusals(refusals: &mut Vec<Refusal>) {
    let mut seen = HashSet::new();
    refusals.retain(|r| seen.insert((r.operator.clone(), r.reason.clone())));
}
