//-----------------------------------------------------------------------------
// Copyright (c) 2026, Oracle and/or its affiliates.
//
// This software is dual-licensed to you under the Universal Permissive License
// (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl and Apache License
// 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose
// either license.
//
// If you elect to accept the software under the Apache License, Version 2.0,
// the following applies:
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//-----------------------------------------------------------------------------

use crate::{
    constants, error::Error, ora_type::OracleNumber, read_buffer::FromBuf,
};
use arrow_array::types::{Decimal128Type, DecimalType};

// Oracle's special NUMBER encodings use the existing scalar conversion policy.
fn special(bytes: &[u8]) -> bool {
    matches!(bytes, [0] | [255, 101])
}

pub(crate) fn integer<T>(bytes: &[u8]) -> Result<T, Error>
where
    T: TryFrom<i128> + for<'a> TryFrom<&'a OracleNumber, Error = Error>,
{
    match scaled_coefficient(bytes, 0) {
        Ok(value) => {
            value.and_then(|v| T::try_from(v).ok()).ok_or_else(|| {
                Error::unsupported_conversion(
                    "number",
                    std::any::type_name::<T>(),
                )
            })
        }
        Err(_) if special(bytes) => {
            T::try_from(&OracleNumber::from_buf(bytes))
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn decimal128(
    bytes: &[u8],
    precision: u8,
    scale: i8,
) -> Result<i128, Error> {
    match scaled_coefficient(bytes, scale) {
        Ok(Some(v))
            if Decimal128Type::is_valid_decimal_precision(v, precision) =>
        {
            return Ok(v);
        }
        Err(_) if special(bytes) => {
            return OracleNumber::from_buf(bytes)
                .as_decimal::<Decimal128Type>(precision, scale);
        }
        Err(error) => return Err(error),
        _ => {}
    }
    // Preserve the existing distinction between precision, rescaling and
    // Arrow validation errors, including the source value in diagnostics.
    let (positive, _, groups) = super::wire_parts(bytes);
    if groups.iter().any(|&g| decode_group(g, positive).is_none()) {
        return Err(Error::invalid_oracle_number(format!("{bytes:x?}")));
    }
    OracleNumber::from_buf(bytes)
        .as_decimal::<Decimal128Type>(precision, scale)
}
// A base-100 mantissa with n groups represents M * 100^(exponent + 1 - n).
// Apply the requested scale before accumulating so a trailing pad digit
// cannot overflow an otherwise representable 38-digit result.
fn scaled_coefficient(bytes: &[u8], scale: i8) -> Result<Option<i128>, Error> {
    let (positive, exponent, groups) = super::wire_parts(bytes);
    if groups.is_empty() {
        return if bytes == [128] {
            Ok(Some(0))
        } else {
            Err(Error::invalid_oracle_number(format!("{bytes:x?}")))
        };
    }
    if groups.len() > constants::ORA_NUM_MAX_DIGITS / 2 {
        return Err(Error::invalid_oracle_number(format!("{bytes:x?}")));
    }
    let shift = 2 * (exponent + 1 - groups.len() as i16) + i16::from(scale);
    let mut coefficient = 0_i128;
    for (index, &encoded) in groups.iter().enumerate() {
        let group = decode_group(encoded, positive).ok_or_else(|| {
            Error::invalid_oracle_number(format!("{bytes:x?}"))
        })?;
        // The number of decimal places contributed by this group, relative
        // to the requested unit. Discarded digits must be exactly zero.
        let places = shift + 2 * (groups.len() - index - 1) as i16;
        let (radix, digit) = match places {
            -1 if group % 10 == 0 => (10, group / 10),
            p if p >= 0 => (100, group),
            _ if group == 0 => continue,
            _ => return Ok(None),
        };
        let Some(next) = coefficient
            .checked_mul(radix)
            .and_then(|n| n.checked_add(i128::from(digit)))
        else {
            return Ok(None);
        };
        coefficient = next;
    }
    if shift > 0 {
        let Some(value) =
            super::power_of_ten::<Decimal128Type>(shift as usize)
                .and_then(|p| coefficient.checked_mul(p))
        else {
            return Ok(None);
        };
        coefficient = value;
    }
    Ok(Some(if positive { coefficient } else { -coefficient }))
}

fn decode_group(encoded: u8, positive: bool) -> Option<u8> {
    let digit = if positive {
        encoded.checked_sub(1)
    } else {
        101_u8.checked_sub(encoded)
    };
    digit.filter(|&g| g < 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Use canonical Oracle base-100 groups. The reference independently expands
    // the wire into decimal digits before applying the scalar conversion.
    #[test]
    fn coefficients_match_materialized_number() {
        for exponent in [-65_i16, -20, -2, -1, 0, 1, 2, 8, 9, 18, 19, 62] {
            for groups in [&[1][..], &[10], &[99], &[1, 0, 10], &[99; 19]] {
                for positive in [true, false] {
                    let header = (193 + exponent) as u8;
                    let mut bytes =
                        vec![if positive { header } else { !header }];
                    bytes.extend(
                        groups
                            .iter()
                            .map(|g| if positive { g + 1 } else { 101 - g }),
                    );
                    if !positive {
                        bytes.push(102);
                    }
                    let n = OracleNumber::from_buf(&bytes);
                    assert_eq!(
                        integer::<i64>(&bytes).ok(),
                        n.to_string().parse::<i64>().ok(),
                        "{n}"
                    );
                    assert_eq!(
                        integer::<u64>(&bytes).ok(),
                        n.to_string().parse::<u64>().ok(),
                        "{n}"
                    );
                    for (precision, scale) in
                        [(5, 2), (38, -20), (38, 0), (38, 2), (38, 38)]
                    {
                        assert_eq!(
                            decimal128(&bytes, precision, scale)
                                .map_err(|e| e.to_string()),
                            n.as_decimal::<Decimal128Type>(precision, scale)
                                .map_err(|e| e.to_string()),
                            "{n} at ({precision},{scale})"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn special_numbers_match_the_materialized_conversion() {
        for bytes in [&[0][..], &[255, 101][..]] {
            let n = OracleNumber::from_buf(bytes);
            assert_eq!(
                integer::<i64>(bytes).map_err(|e| e.to_string()),
                i64::try_from(&n).map_err(|e| e.to_string())
            );
            assert_eq!(
                integer::<u64>(bytes).map_err(|e| e.to_string()),
                u64::try_from(&n).map_err(|e| e.to_string())
            );
            assert_eq!(
                decimal128(bytes, 38, 0).map_err(|e| e.to_string()),
                n.as_decimal::<Decimal128Type>(38, 0)
                    .map_err(|e| e.to_string())
            );
        }
    }
}
