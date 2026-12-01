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
use crate::{FromDbValue, error::Error, row::ColumnData};
use arrow_array::{ArrayRef, StringArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use std::sync::Arc;

// Own the Arrow values buffer so a repeat can append from within it even if
// it reallocates. StringBuilder exposes its values only as a borrowed slice.
pub(super) struct VarcharWriter {
    values: String,
    offsets: Vec<i32>,
    validity: NullBufferBuilder,
    carry: Option<String>,
}

impl VarcharWriter {
    pub(super) fn new() -> Self {
        Self {
            values: String::new(),
            offsets: vec![0],
            validity: NullBufferBuilder::new(0),
            carry: None,
        }
    }

    fn last_start(&self) -> Option<usize> {
        let i = self.validity.len().checked_sub(1)?;
        self.validity.is_valid(i).then(|| self.offsets[i] as usize)
    }

    fn end_value(&mut self, valid: bool) {
        self.offsets.push(
            i32::try_from(self.values.len()).expect("Utf8 offset overflow"),
        );
        self.validity.append(valid);
    }

    fn append_str(&mut self, value: Option<&str>) {
        if let Some(s) = value {
            self.values.push_str(s);
        }
        self.end_value(value.is_some());
    }
}

impl WireWriter for VarcharWriter {
    fn append_bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let value = if bytes.is_empty() {
            None
        } else {
            Some(std::str::from_utf8(bytes)?)
        };
        self.append_str(value);
        Ok(())
    }

    fn repeat(&mut self) {
        let valid = if let Some(start) = self.last_start() {
            self.values.extend_from_within(start..);
            true
        } else if self.validity.is_empty()
            && let Some(s) = &self.carry
        {
            self.values.push_str(s);
            true
        } else {
            false
        };
        self.end_value(valid);
    }
}

impl ColumnWriter for VarcharWriter {
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error> {
        self.append_str(Option::<&str>::from_db_value(value)?);
        Ok(())
    }

    fn finish(&mut self) -> ArrayRef {
        if !self.validity.is_empty() {
            self.carry =
                self.last_start().map(|start| self.values[start..].to_owned());
        }
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        Arc::new(StringArray::new(
            OffsetBuffer::new(offsets.into()),
            std::mem::take(&mut self.values).into_bytes().into(),
            self.validity.finish(),
        ))
    }

    fn wire_writer(&mut self) -> Option<&mut dyn WireWriter> {
        Some(self)
    }
}
