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

use super::fetch::ColumnWriter;
use crate::{
    FromDbValue, client::Client, constants, db_type::DbType, error::Error,
    ora_type::OracleNumber, read_buffer::FromBuf, row::ColumnData, utils,
};
use arrow_array::{ArrayRef, GenericByteArray, types::ByteArrayType};
use arrow_buffer::{ArrowNativeType, NullBufferBuilder, OffsetBuffer};
use std::{borrow::Cow, sync::Arc};

#[derive(Clone, Copy)]
enum Encoding {
    Utf8,
    Binary,
    National,
    Number,
}

// Own the values buffer so a repeated value can be copied in place, even across a reallocation.
pub(super) struct BytesWriter<T: ByteArrayType> {
    encoding: Encoding,
    values: Vec<u8>,
    offsets: Vec<T::Offset>,
    validity: NullBufferBuilder,
    carry: Option<Vec<u8>>,
}

impl<T: ByteArrayType> BytesWriter<T> {
    pub(super) fn new(db_type: &'static DbType) -> Self {
        Self {
            encoding: if db_type.is_binary_type() {
                Encoding::Binary
            } else if db_type == crate::DB_TYPE_NUMBER {
                Encoding::Number
            } else if db_type.csfrm == constants::CS_FORM_NCHAR {
                Encoding::National
            } else {
                Encoding::Utf8
            },
            values: Vec::new(),
            offsets: vec![T::Offset::usize_as(0)],
            validity: NullBufferBuilder::new(0),
            carry: None,
        }
    }
    fn last_start(&self) -> Option<usize> {
        let i = self.validity.len().checked_sub(1)?;
        self.validity.is_valid(i).then(|| self.offsets[i].as_usize())
    }
    fn end_value(&mut self, valid: bool) {
        self.offsets.push(
            T::Offset::from_usize(self.values.len())
                .expect("Arrow byte array offset overflow"),
        );
        self.validity.append(valid);
    }
    fn append_slice(&mut self, value: Option<&[u8]>) {
        if let Some(s) = value {
            self.values.extend_from_slice(s);
        }
        self.end_value(value.is_some());
    }
}

impl<T: ByteArrayType> ColumnWriter for BytesWriter<T> {
    fn append_bytes(&mut self, bytes: &[u8], _: &Client) -> Result<(), Error> {
        if bytes.is_empty() {
            self.end_value(false);
        } else {
            match self.encoding {
                Encoding::Utf8 => self.append_slice(Some(
                    std::str::from_utf8(bytes)?.as_bytes(),
                )),
                Encoding::Binary => self.append_slice(Some(bytes)),
                Encoding::Number => self.append_slice(Some(
                    OracleNumber::from_buf(bytes).to_string().as_bytes(),
                )),
                Encoding::National => self.append_slice(Some(
                    utils::utf16be_bytes_to_string(bytes)?.as_bytes(),
                )),
            }
        }
        Ok(())
    }

    fn repeat(&mut self) {
        let valid = if let Some(start) = self.last_start() {
            self.values.extend_from_within(start..);
            true
        } else if self.validity.is_empty()
            && let Some(s) = &self.carry
        {
            self.values.extend_from_slice(s);
            true
        } else {
            false
        };
        self.end_value(valid);
    }

    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error> {
        if matches!(self.encoding, Encoding::Binary) {
            self.append_slice(Option::<&[u8]>::from_db_value(value)?);
        } else {
            let s = Option::<Cow<'_, str>>::from_db_value(value)?;
            self.append_slice(s.as_deref().map(str::as_bytes));
        }
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        if let Some(start) = self.last_start() {
            self.values[start..]
                .clone_into(self.carry.get_or_insert_with(Vec::new));
        } else if !self.validity.is_empty() {
            self.carry = None;
        }
        let offsets =
            std::mem::replace(&mut self.offsets, vec![T::Offset::usize_as(0)]);
        Arc::new(GenericByteArray::<T>::new(
            OffsetBuffer::new(offsets.into()),
            std::mem::take(&mut self.values).into(),
            self.validity.finish(),
        ))
    }
}
