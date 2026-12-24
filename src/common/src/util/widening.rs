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

//! Lossless widenings of exact numeric types, for the in-place conversion of the state of a
//! consumer whose read columns widen (`docs/fork/alter-view-in-place.md`, conversion of a
//! widened type).
//!
//! Only exact types take part: `SMALLINT` → `INT` → `BIGINT` → `NUMERIC`. Every value of the
//! narrow type has exactly one value of the wider type, and both compare, hash-join and order
//! the same way. Floating-point types never do: a consumer of a changed floating-point column is
//! always recomputed.

use crate::types::{DataType, Datum, Decimal, ScalarImpl};

/// Rank of an exact numeric type in the widening chain.
fn rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int16 => Some(0),
        DataType::Int32 => Some(1),
        DataType::Int64 => Some(2),
        DataType::Decimal => Some(3),
        _ => None,
    }
}

/// Whether `data_type` takes part in the widenings: `SMALLINT`, `INT`, `BIGINT` or `NUMERIC`.
pub fn is_exact_numeric(data_type: &DataType) -> bool {
    rank(data_type).is_some()
}

/// Whether every value of `from` converts without loss to a value of `to`, a different type.
pub fn is_exact_widening(from: &DataType, to: &DataType) -> bool {
    matches!((rank(from), rank(to)), (Some(f), Some(t)) if f < t)
}

/// Whether `data_type` is a floating-point type, always recomputed.
pub fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

/// Converts `scalar` to `to`, when the conversion is exact. `None` otherwise (another type, or a
/// value out of the range of `to`).
pub fn widen_scalar(scalar: ScalarImpl, to: &DataType) -> Option<ScalarImpl> {
    let value: i64 = match scalar {
        ScalarImpl::Int16(v) => v.into(),
        ScalarImpl::Int32(v) => v.into(),
        ScalarImpl::Int64(v) => v,
        ScalarImpl::Decimal(d) => {
            return matches!(to, DataType::Decimal).then_some(ScalarImpl::Decimal(d));
        }
        _ => return None,
    };
    match to {
        DataType::Int16 => i16::try_from(value).ok().map(ScalarImpl::Int16),
        DataType::Int32 => i32::try_from(value).ok().map(ScalarImpl::Int32),
        DataType::Int64 => Some(ScalarImpl::Int64(value)),
        DataType::Decimal => Some(ScalarImpl::Decimal(Decimal::from(value))),
        _ => None,
    }
}

/// Converts `datum` to `to`: NULL stays NULL. `None` when a value does not convert exactly.
pub fn widen_datum(datum: Datum, to: &DataType) -> Option<Datum> {
    match datum {
        None => Some(None),
        Some(scalar) => widen_scalar(scalar, to).map(Some),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_widening() {
        use DataType::*;
        assert!(is_exact_widening(&Int16, &Int32));
        assert!(is_exact_widening(&Int16, &Decimal));
        assert!(is_exact_widening(&Int32, &Int64));
        assert!(is_exact_widening(&Int64, &Decimal));
        assert!(!is_exact_widening(&Int32, &Int32));
        assert!(!is_exact_widening(&Int64, &Int32));
        assert!(!is_exact_widening(&Float32, &Float64));
        assert!(!is_exact_widening(&Int32, &Float64));
        assert!(!is_exact_widening(&Varchar, &Decimal));
    }

    #[test]
    fn test_widen_datum() {
        assert_eq!(
            widen_datum(Some(ScalarImpl::Int32(i32::MIN)), &DataType::Int64),
            Some(Some(ScalarImpl::Int64(i32::MIN as i64)))
        );
        assert_eq!(
            widen_datum(Some(ScalarImpl::Int64(i64::MAX)), &DataType::Decimal),
            Some(Some(ScalarImpl::Decimal(Decimal::from(i64::MAX))))
        );
        assert_eq!(
            widen_datum(Some(ScalarImpl::Int16(-7)), &DataType::Int32),
            Some(Some(ScalarImpl::Int32(-7)))
        );
        assert_eq!(widen_datum(None, &DataType::Int64), Some(None));
        // Out of range, or not an exact type.
        assert_eq!(
            widen_datum(Some(ScalarImpl::Int64(1 << 40)), &DataType::Int32),
            None
        );
        assert_eq!(
            widen_datum(Some(ScalarImpl::Float64(1.0.into())), &DataType::Decimal),
            None
        );
    }
}
