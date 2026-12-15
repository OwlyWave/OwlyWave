// Copyright 2022 RisingWave Labs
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

use risingwave_common::array::{Array, ArrayImpl, BoolArray, I64Array, Op};
use risingwave_common::bitmap::{Bitmap, BitmapBuilder};

use super::filter::UpsertFilterExecutor;
use crate::executor::prelude::*;

pub struct ExpandExecutor {
    input: Executor,
    column_subsets: Vec<Vec<usize>>,
    /// Fork: for each subset, an optional input column of type boolean: the copy of a row for
    /// that subset is made only when the column is `TRUE` (empty: no subset has a condition).
    conditions: Vec<Option<usize>>,
    /// Whether the input is an upsert stream: a conditional copy is then filtered as the upsert
    /// filter does.
    upsert: bool,
}

impl ExpandExecutor {
    pub fn new(input: Executor, column_subsets: Vec<Vec<usize>>) -> Self {
        Self::new_with_conditions(input, column_subsets, vec![], false)
    }

    pub fn new_with_conditions(
        input: Executor,
        column_subsets: Vec<Vec<usize>>,
        conditions: Vec<Option<usize>>,
        upsert: bool,
    ) -> Self {
        Self {
            input,
            column_subsets,
            conditions,
            upsert,
        }
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(self) {
        #[for_await]
        for msg in self.input.execute() {
            let input = match msg? {
                Message::Chunk(c) => c,
                m => {
                    yield m;
                    continue;
                }
            };
            // The upsert filter makes every row of its output visible: the rows of an upsert
            // stream that are not visible are dropped first.
            let input = if self.upsert && self.conditions.iter().any(Option::is_some) {
                input.compact_vis()
            } else {
                input
            };
            for (i, subsets) in self.column_subsets.iter().enumerate() {
                // A conditional copy: the rows whose condition is `TRUE`, the visible ones.
                let condition = match self.conditions.get(i).copied().flatten() {
                    Some(column) => {
                        let ArrayImpl::Bool(values) = &**input.column_at(column) else {
                            panic!("the condition of a subset is not a boolean column");
                        };
                        let kept = input.visibility() & &values.to_bitmap();
                        if kept.count_ones() == 0 && !self.upsert {
                            continue;
                        }
                        Some(kept)
                    }
                    None => None,
                };
                let flags =
                    I64Array::from_iter(std::iter::repeat_n(i as i64, input.capacity())).into_ref();
                let (mut columns, vis) = input.data_chunk().keep_columns(subsets).into_parts();
                columns.extend(input.columns().iter().cloned());
                columns.push(flags);
                let chunk = StreamChunk::with_visibility(input.ops(), columns, vis);
                let chunk = match condition {
                    // As a filter of the copies: a `U-`/`U+` pair of which one row only is kept
                    // becomes a `-` or a `+`.
                    Some(kept) => {
                        if self.upsert {
                            let len = kept.len();
                            let kept = BoolArray::new(kept, Bitmap::ones(len));
                            UpsertFilterExecutor::filter(chunk, Arc::new(ArrayImpl::Bool(kept)))?
                        } else {
                            keep_rows(chunk, &kept)
                        }
                    }
                    None => Some(chunk),
                };
                if let Some(chunk) = chunk {
                    yield Message::Chunk(chunk);
                }
            }
        }
    }
}

/// The rows of a copy whose bit is set in `kept` (which holds the visibility of the input), as a
/// filter keeps them: an update pair of which only one row is kept becomes a `-` or a `+`. Unlike
/// the filter executor, any sequence of operations is accepted: a filter below may have left an
/// update pair with one invisible row followed by a `-` or a `+`, or the reverse.
fn keep_rows(chunk: StreamChunk, kept: &Bitmap) -> Option<StreamChunk> {
    let (data, ops) = chunk.into_parts();
    let (columns, _) = data.into_parts();
    let n = ops.len();
    let mut new_ops = Vec::with_capacity(n);
    let mut visibility = BitmapBuilder::with_capacity(n);
    let mut row = 0;
    while row < n {
        if ops[row] == Op::UpdateDelete && row + 1 < n && ops[row + 1] == Op::UpdateInsert {
            match (kept.is_set(row), kept.is_set(row + 1)) {
                (true, false) => {
                    new_ops.extend([Op::Delete, Op::UpdateInsert]);
                    visibility.append(true);
                    visibility.append(false);
                }
                (false, true) => {
                    new_ops.extend([Op::UpdateDelete, Op::Insert]);
                    visibility.append(false);
                    visibility.append(true);
                }
                (old, new) => {
                    new_ops.extend([Op::UpdateDelete, Op::UpdateInsert]);
                    visibility.append(old);
                    visibility.append(new);
                }
            }
            row += 2;
            continue;
        }
        // A row of an update pair alone: its partner is not in the chunk or not a partner.
        new_ops.push(match ops[row] {
            Op::UpdateDelete => Op::Delete,
            Op::UpdateInsert => Op::Insert,
            op => op,
        });
        visibility.append(kept.is_set(row));
        row += 1;
    }
    let visibility = visibility.finish();
    (visibility.count_ones() > 0)
        .then(|| StreamChunk::with_visibility(new_ops, columns, visibility))
}

impl Debug for ExpandExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExpandExecutor")
            .field("column_subsets", &self.column_subsets)
            .field("conditions", &self.conditions)
            .finish()
    }
}

impl Execute for ExpandExecutor {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;
    use risingwave_common::array::{StreamChunk, StreamChunkTestExt};
    use risingwave_common::catalog::{Field, Schema};
    use risingwave_common::types::DataType;

    use super::ExpandExecutor;
    use crate::executor::test_utils::MockSource;
    use crate::executor::{Execute, StreamKey};

    #[tokio::test]
    async fn test_expand() {
        let chunk1 = StreamChunk::from_pretty(
            " I I I
            + 1 4 1
            + 5 2 2 D
            + 6 6 3
            - 7 5 4",
        );
        let source = MockSource::with_chunks(vec![chunk1]).into_executor(
            Schema::new(vec![
                Field::unnamed(DataType::Int64),
                Field::unnamed(DataType::Int64),
                Field::unnamed(DataType::Int64),
            ]),
            StreamKey::new(),
        );

        let column_subsets = vec![vec![0, 1], vec![1, 2]];
        let mut expand = ExpandExecutor::new(source, column_subsets)
            .boxed()
            .execute();

        let chunk = expand.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I I I I I I I
                + 1 4 . 1 4 1 0
                + 5 2 . 5 2 2 0 D
                + 6 6 . 6 6 3 0
                - 7 5 . 7 5 4 0"
            )
        );

        let chunk = expand.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!(
            chunk,
            StreamChunk::from_pretty(
                " I I I I I I I
                + . 4 1 1 4 1 1
                + . 2 2 5 2 2 1 D
                + . 6 3 6 6 3 1
                - . 5 4 7 5 4 1"
            )
        );
    }

    #[tokio::test]
    async fn test_expand_with_conditions() {
        // Columns: a key, the condition of the first copy, the condition of the second copy.
        let chunk = StreamChunk::from_pretty(
            "  I B B
            +  1 t f
            +  2 . t
            -  3 t t
            U- 4 t f
            U+ 4 f t
            U- 5 t t
            U+ 5 t .
            +  6 t t D
            U- 7 t t D
            U+ 7 t f
            U- 8 t t
            U+ 8 t t D",
        );
        let source = MockSource::with_chunks(vec![chunk]).into_executor(
            Schema::new(vec![
                Field::unnamed(DataType::Int64),
                Field::unnamed(DataType::Boolean),
                Field::unnamed(DataType::Boolean),
            ]),
            StreamKey::new(),
        );
        let mut expand = ExpandExecutor::new_with_conditions(
            source,
            vec![vec![0], vec![0]],
            vec![Some(1), Some(2)],
            false,
        )
        .boxed()
        .execute();

        // The first copy: a `U-` whose `U+` is dropped becomes a `-`.
        let chunk = expand.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!(
            chunk.compact_vis(),
            StreamChunk::from_pretty(
                "  I B B I B B I
                +  1 . . 1 t f 0
                -  3 . . 3 t t 0
                -  4 . . 4 t f 0
                U- 5 . . 5 t t 0
                U+ 5 . . 5 t . 0
                +  7 . . 7 t f 0
                -  8 . . 8 t t 0"
            )
        );
        // The second copy: a `U+` whose `U-` is dropped becomes a `+`.
        let chunk = expand.next().await.unwrap().unwrap().into_chunk().unwrap();
        assert_eq!(
            chunk.compact_vis(),
            StreamChunk::from_pretty(
                "  I B B I B B I
                +  2 . . 2 . t 1
                -  3 . . 3 t t 1
                +  4 . . 4 f t 1
                -  5 . . 5 t t 1
                -  8 . . 8 t t 1"
            )
        );
    }
}
