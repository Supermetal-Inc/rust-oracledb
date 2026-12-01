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

use super::fetch::{ColumnWriter, WireWriter};
use crate::{
    FromDbValue, constants, error::Error, ora_type::OracleNumber,
    read_buffer::FromBuf, row::ColumnData,
};
use arrow_array::{
    ArrayRef,
    builder::{ArrayBuilder, PrimitiveBuilder},
    types::{ArrowPrimitiveType, Decimal128Type, DecimalType, Int32Type},
};

pub(super) trait DirectNumber: ArrowPrimitiveType {
    type Options: Copy + Send + Sync;
    fn decode(
        bytes: &[u8],
        options: Self::Options,
    ) -> Result<Self::Native, Error>;
    fn staged(
        value: ColumnData<'_>,
        options: Self::Options,
    ) -> Result<Option<Self::Native>, Error>;
}

pub(super) struct NumberWriter<T: DirectNumber> {
    pub(super) builder: PrimitiveBuilder<T>,
    pub(super) options: T::Options,
    pub(super) previous: Option<T::Native>,
}

impl<T: DirectNumber> WireWriter for NumberWriter<T> {
    fn append_bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.previous = if bytes.is_empty() {
            None
        } else {
            Some(T::decode(bytes, self.options)?)
        };
        self.repeat();
        Ok(())
    }
    fn repeat(&mut self) {
        self.builder.append_option(self.previous);
    }
}

impl<T: DirectNumber> ColumnWriter for NumberWriter<T> {
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error> {
        self.previous = T::staged(value, self.options)?;
        self.repeat();
        Ok(())
    }
    fn finish(&mut self) -> ArrayRef {
        ArrayBuilder::finish(&mut self.builder)
    }
    fn wire_writer(&mut self) -> Option<&mut dyn WireWriter> {
        Some(self)
    }
}

impl DirectNumber for Int32Type {
    type Options = ();
    fn decode(bytes: &[u8], _: ()) -> Result<i32, Error> {
        scaled_coefficient(bytes, 0)?
            .and_then(|v| i32::try_from(v).ok())
            .ok_or_else(|| Error::unsupported_conversion("number", "i32"))
    }
    fn staged(value: ColumnData<'_>, _: ()) -> Result<Option<i32>, Error> {
        Option::<i32>::from_db_value(value)
    }
}

impl DirectNumber for Decimal128Type {
    type Options = (u8, i8);
    fn decode(
        bytes: &[u8],
        (precision, scale): Self::Options,
    ) -> Result<i128, Error> {
        if let Some(value) = scaled_coefficient(bytes, scale)?
            && Self::is_valid_decimal_precision(value, precision)
        {
            return Ok(value);
        }
        // Preserve the existing distinction between precision, rescaling and
        // Arrow validation errors, including the source value in diagnostics.
        let groups = &bytes[1..];
        let positive = bytes[0] >= 128;
        let groups = if positive {
            groups
        } else {
            groups.strip_suffix(&[102]).unwrap_or(groups)
        };
        if groups.iter().any(|&g| decode_group(g, positive).is_none()) {
            return Err(Error::invalid_oracle_number(format!("{bytes:x?}")));
        }
        OracleNumber::from_buf(bytes).as_decimal128(precision, scale)
    }
    fn staged(
        value: ColumnData<'_>,
        (precision, scale): Self::Options,
    ) -> Result<Option<i128>, Error> {
        Option::<OracleNumber>::from_db_value(value)?
            .map(|n| n.as_decimal128(precision, scale))
            .transpose()
    }
}

// A base-100 mantissa with n groups represents M * 100^(exponent + 1 - n).
// Apply the requested scale before accumulating so a trailing pad digit
// cannot overflow an otherwise representable 38-digit result.
fn scaled_coefficient(bytes: &[u8], scale: i8) -> Result<Option<i128>, Error> {
    let (&header, encoded) = bytes.split_first().expect("non-null NUMBER");
    let positive = header >= 128;
    let groups = if positive {
        encoded
    } else {
        encoded.strip_suffix(&[102]).unwrap_or(encoded)
    };
    if groups.is_empty() {
        return if bytes == [128] {
            Ok(Some(0))
        } else {
            Err(Error::invalid_oracle_number(format!("{bytes:x?}")))
        };
    }
    let exponent = i16::from(if positive { header } else { !header }) - 193;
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
        let Some(value) = 10_i128
            .checked_pow(shift as u32)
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
