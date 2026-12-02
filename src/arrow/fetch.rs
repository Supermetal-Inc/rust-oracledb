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

//-----------------------------------------------------------------------------
// fetch.rs
//
// Defines support for fetching query results as Arrow record batches.
//-----------------------------------------------------------------------------

use crate::{
    client::Client,
    read_buffer::{FromBuf, ReadBuffer},
};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Decimal128Builder, Decimal256Builder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder,
    Int64Builder, TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder, TimestampSecondBuilder, UInt8Builder,
    UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow_array::types::{
    BinaryType, Decimal128Type, Decimal256Type, LargeBinaryType,
    LargeUtf8Type, Utf8Type, validate_decimal_precision_and_scale,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};

use super::bytes::BytesWriter;
use crate::FromDbValue;
use crate::bind_params::BindParameters;
use crate::constants;
use crate::error::Error;
use crate::metadata::Metadata;
use crate::ora_type::OracleNumber;
use crate::ora_type::OracleTimestamp;
use crate::ora_type::number::wire as number;
use crate::response::Response;
use crate::row::ColumnData;
use crate::row::DbRow;
use crate::statement::Statement;

/// Streams query results as Arrow record batches.
///
/// Created by
/// [Connection::query_arrow_batches()](crate::Connection::query_arrow_batches)
/// or [Statement::query_arrow_batches()].
///
/// Implements Arrow's [RecordBatchReader] interface, which exposes a schema
/// and yields one [RecordBatch] at a time. Use it to process query results
/// incrementally instead of collecting the full result into one batch.
///
/// The schema is available before iteration. Use
/// [crate::StatementBuilder::arrow_batch_size()] to control output batch size.
/// The default output batch size is 1,024 rows. Errors are returned as
/// [ArrowError::ExternalError] containing the original [Error].
pub struct ArrowBatchReader<'params> {
    statement: Statement,
    params: BindParameters<'params>,
    param_index: usize,
    pending_rows: std::vec::IntoIter<DbRow>,
    column_info: Vec<Metadata>,
    creator: RecordBatchCreator,
    last_row: Option<DbRow>,
    end_of_fetch: bool,
}

impl<'params> ArrowBatchReader<'params> {
    /// Fills a batch up to the caller's row limit, across fetches and inputs.
    fn get_next_batch(&mut self, limit: usize) -> Result<RecordBatch, Error> {
        loop {
            if let Some(batch) = self.creator.ready.pop_front() {
                return Ok(batch);
            }
            if let Some(error) = self.creator.conversion_error.take() {
                return Err(error);
            }
            while let Some(row) = self.pending_rows.next() {
                self.creator.add_row(&row)?;
                if self.pending_rows.len() == 0 && !self.end_of_fetch {
                    self.last_row = Some(row);
                }
                if let Some(batch) = self.creator.finish_row(limit)? {
                    return Ok(batch);
                }
            }
            let response = if !self.end_of_fetch {
                self.statement.fetch_arrow(
                    self.last_row.take(),
                    &mut self.creator,
                    limit,
                )?
            } else if self.param_index < self.params.num_rows() {
                let response = self.statement.get_execute_response(
                    self.params.slice(self.param_index, 1),
                    false,
                )?;
                self.param_index += 1;
                response
            } else {
                return self.creator.create_batch();
            };
            self.process_response(response);
        }
    }

    /// Returns whether any more batches remain. This is true if there are
    /// pending rows, pending fetches or pending inputs.
    fn has_more_batches(&self) -> bool {
        !self.creator.ready.is_empty()
            || self.creator.conversion_error.is_some()
            || self.creator.rows != 0
            || self.pending_rows.len() > 0
            || !self.end_of_fetch
            || self.param_index < self.params.num_rows()
    }

    /// Processes a response from the database.
    fn process_response(&mut self, mut response: Response) {
        self.end_of_fetch = response.is_end_of_fetch();
        if let Some(rows) = response.take_rows() {
            self.pending_rows = rows.into_iter();
        }
    }

    /// Collects all responses into one batch without concatenating arrays.
    pub(crate) fn into_single_batch(mut self) -> Result<RecordBatch, Error> {
        self.get_next_batch(usize::MAX)
    }

    /// Executes the first set of parameters and determines the schema.
    pub(crate) fn new(
        mut statement: Statement,
        params: BindParameters<'params>,
    ) -> Result<Self, Error> {
        let response =
            statement.get_execute_response(params.slice(0, 1), false)?;
        let column_info = statement.out_metadata().to_vec();
        let schema =
            if let Some(schema) = statement.options().requested_schema() {
                if schema.fields().len() != column_info.len() {
                    return Err(Error::wrong_arrow_schema_length(
                        schema.fields().len(),
                        column_info.len(),
                    ));
                }
                schema.clone()
            } else {
                Arc::new(default_schema(&column_info)?)
            };
        let creator = RecordBatchCreator::new(schema, &column_info)?;
        let mut reader = Self {
            statement,
            params,
            param_index: 1,
            pending_rows: Default::default(),
            column_info,
            creator,
            last_row: None,
            end_of_fetch: false,
        };
        reader.process_response(response);
        Ok(reader)
    }

    /// Returns the database column metadata, available before the first batch.
    pub fn columns(&self) -> &[Metadata] {
        &self.column_info
    }

    /// Returns the Arrow schema, available before the first batch.
    pub fn schema(&self) -> SchemaRef {
        self.creator.schema.clone()
    }
}

impl Iterator for ArrowBatchReader<'_> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.has_more_batches() {
            match self
                .get_next_batch(self.statement.options().arrow_batch_size())
            {
                Ok(batch) => (batch.num_rows() != 0).then_some(Ok(batch)),
                Err(error) => {
                    self.pending_rows = Default::default();
                    self.last_row = None;
                    self.creator.ready.clear();
                    self.creator.rows = 0;
                    self.creator.conversion_error = None;
                    self.end_of_fetch = true;
                    self.param_index = self.params.num_rows();
                    Some(Err(ArrowError::ExternalError(Box::new(error))))
                }
            }
        } else {
            None
        }
    }
}

impl RecordBatchReader for ArrowBatchReader<'_> {
    fn schema(&self) -> SchemaRef {
        ArrowBatchReader::schema(self)
    }
}

/// Returns the default schema to use for fetching data in the Arrow format.
fn default_schema(columns: &[Metadata]) -> Result<Schema, Error> {
    let mut fields: Vec<Field> = Vec::with_capacity(columns.len());
    for col in columns {
        let data_type = default_type(col)?;
        let metadata =
            HashMap::from([("oracle.type-name".to_string(), col.data_type())]);
        fields.push(
            Field::new(col.name(), data_type, col.nullable())
                .with_metadata(metadata),
        );
    }
    Ok(Schema::new(fields))
}

/// Returns the default type to use for fetching data in the Arrow format.
fn default_type(col: &Metadata) -> Result<DataType, Error> {
    let db_type = col.db_type();
    if db_type == crate::DB_TYPE_LONG
        || db_type == crate::DB_TYPE_LONG_NVARCHAR
    {
        Ok(DataType::LargeUtf8)
    } else if db_type == crate::DB_TYPE_LONG_RAW {
        Ok(DataType::LargeBinary)
    } else if db_type.is_string_type() {
        Ok(DataType::Utf8)
    } else if db_type.is_binary_type() {
        Ok(DataType::Binary)
    } else if col.db_type().is_date_type() {
        let unit = match col.scale() {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        };
        let timezone = match db_type.ora_type_num {
            constants::ORA_TYPE_NUM_TIMESTAMP_TZ
            | constants::ORA_TYPE_NUM_TIMESTAMP_LTZ => Some("UTC".into()),
            _ => None,
        };
        Ok(DataType::Timestamp(unit, timezone))
    } else {
        match col.db_type().ora_type_num {
            constants::ORA_TYPE_NUM_BINARY_DOUBLE => Ok(DataType::Float64),
            constants::ORA_TYPE_NUM_BINARY_FLOAT => Ok(DataType::Float32),
            constants::ORA_TYPE_NUM_BOOLEAN => Ok(DataType::Boolean),
            constants::ORA_TYPE_NUM_NUMBER => {
                let precision = col.precision();
                let scale = col.scale();
                // Arrow decimal values require a fixed precision and scale.
                // Oracle uses a precision of 0 to indicate that the precision
                // and scale of the stored numbers may vary. Arrow decimal
                // values also require that the absolute value of the scale
                // does not exceed precision. If these constraints are not met
                // then Float64 is used instead.
                if precision == 0 || scale.unsigned_abs() > precision {
                    Ok(DataType::Float64)
                } else if scale != 0 || precision > 18 {
                    Ok(DataType::Decimal128(precision, scale))
                } else if precision <= 2 {
                    Ok(DataType::Int8)
                } else if precision <= 4 {
                    Ok(DataType::Int16)
                } else if precision <= 9 {
                    Ok(DataType::Int32)
                } else {
                    Ok(DataType::Int64)
                }
            }
            _ => Err(Error::unsupported_db_type(col.db_type())),
        }
    }
}

pub(super) trait ColumnWriter: Send + Sync {
    fn append_bytes(
        &mut self,
        bytes: &[u8],
        client: &Client,
    ) -> Result<(), Error>;
    fn repeat(&mut self);
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error>;
    fn finish(&mut self) -> ArrayRef;
}

struct ScalarWriter<B, N, D, S, A> {
    builder: B,
    previous: Option<N>,
    decode: D,
    staged: S,
    push: A,
}

impl<B, N, D, S, A> ColumnWriter for ScalarWriter<B, N, D, S, A>
where
    B: ArrayBuilder,
    N: Copy + Send + Sync,
    D: Fn(&[u8], &Client) -> Result<N, Error> + Send + Sync,
    S: Fn(ColumnData<'_>) -> Result<Option<N>, Error> + Send + Sync,
    A: Fn(&mut B, Option<N>) + Send + Sync,
{
    fn append_bytes(
        &mut self,
        bytes: &[u8],
        client: &Client,
    ) -> Result<(), Error> {
        self.previous = if bytes.is_empty() {
            None
        } else {
            Some((self.decode)(bytes, client)?)
        };
        self.repeat();
        Ok(())
    }
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error> {
        self.previous = (self.staged)(value)?;
        self.repeat();
        Ok(())
    }
    fn repeat(&mut self) {
        (self.push)(&mut self.builder, self.previous);
    }
    fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }
}

fn column_writer(
    field: &Field,
    column: &Metadata,
) -> Result<Box<dyn ColumnWriter>, Error> {
    let data_type = field.data_type();
    if let DataType::Decimal128(precision, scale) = data_type {
        validate_decimal_precision_and_scale::<Decimal128Type>(
            *precision, *scale,
        )?;
    }
    if let DataType::Decimal256(precision, scale) = data_type {
        validate_decimal_precision_and_scale::<Decimal256Type>(
            *precision, *scale,
        )?;
    }
    let db = column.db_type();
    let is_number = db == crate::DB_TYPE_NUMBER;
    let is_text = db.is_string_type() || is_number;
    macro_rules! scalar {
        ($builder:ty, $decode:expr) => {
            scalar!($builder, $decode, |v: ColumnData<'_>| {
                Option::from_db_value(v)
            })
        };
        ($builder:ty, $decode:expr, $stage:expr) => {
            Box::new(ScalarWriter {
                builder: <$builder>::with_capacity(0)
                    .with_data_type(data_type.clone()),
                previous: None,
                decode: $decode,
                staged: $stage,
                push: <$builder>::append_option,
            })
        };
    }
    macro_rules! integer {
        ($b:ty) => {
            scalar!($b, |bytes: &[u8], _: &Client| number::integer(bytes))
        };
    }
    macro_rules! float {
        ($b:ty, $n:ty) => {
            scalar!($b, move |bytes: &[u8], _: &Client| if is_number {
                OracleNumber::from_buf(bytes).as_float::<$n>()
            } else {
                Ok(<$n>::from_buf(bytes))
            })
        };
    }
    Ok(match *data_type {
        DataType::Utf8 if is_text => {
            Box::new(BytesWriter::<Utf8Type>::new(db))
        }
        DataType::LargeUtf8 if is_text => {
            Box::new(BytesWriter::<LargeUtf8Type>::new(db))
        }
        DataType::Binary if db.is_binary_type() => {
            Box::new(BytesWriter::<BinaryType>::new(db))
        }
        DataType::LargeBinary if db.is_binary_type() => {
            Box::new(BytesWriter::<LargeBinaryType>::new(db))
        }
        DataType::Boolean if db == crate::DB_TYPE_BOOLEAN => {
            Box::new(ScalarWriter {
                builder: BooleanBuilder::with_capacity(0),
                previous: None,
                decode: |bytes: &[u8], _: &Client| Ok(bool::from_buf(bytes)),
                staged: |v: ColumnData<'_>| Option::<bool>::from_db_value(v),
                push: BooleanBuilder::append_option,
            })
        }
        DataType::Int8 if is_number => integer!(Int8Builder),
        DataType::Int16 if is_number => integer!(Int16Builder),
        DataType::Int32 if is_number => integer!(Int32Builder),
        DataType::Int64 if is_number => integer!(Int64Builder),
        DataType::UInt8 if is_number => integer!(UInt8Builder),
        DataType::UInt16 if is_number => integer!(UInt16Builder),
        DataType::UInt32 if is_number => integer!(UInt32Builder),
        DataType::UInt64 if is_number => integer!(UInt64Builder),
        DataType::Float32
            if is_number || db == crate::DB_TYPE_BINARY_FLOAT =>
        {
            float!(Float32Builder, f32)
        }
        DataType::Float64
            if is_number || db == crate::DB_TYPE_BINARY_DOUBLE =>
        {
            float!(Float64Builder, f64)
        }
        DataType::Decimal128(p, s) if is_number => scalar!(
            Decimal128Builder,
            move |bytes: &[u8], _: &Client| number::decimal128(bytes, p, s),
            move |v: ColumnData<'_>| Option::<OracleNumber>::from_db_value(v)?
                .map(|n| n.as_decimal::<Decimal128Type>(p, s))
                .transpose()
        ),
        DataType::Decimal256(p, s) if is_number => scalar!(
            Decimal256Builder,
            move |bytes: &[u8], _: &Client| {
                OracleNumber::from_buf(bytes)
                    .as_decimal::<Decimal256Type>(p, s)
            },
            move |v: ColumnData<'_>| Option::<OracleNumber>::from_db_value(v)?
                .map(|n| n.as_decimal::<Decimal256Type>(p, s))
                .transpose()
        ),
        DataType::Timestamp(unit, _) if db.is_date_type() => {
            let decode = move |bytes: &[u8], client: &Client| {
                OracleTimestamp::from_fetch_bytes(bytes, db, client)?
                    .to_timestamp(unit)
            };
            let staged = move |v: ColumnData<'_>| {
                Option::<OracleTimestamp>::from_db_value(v)?
                    .map(|t| t.to_timestamp(unit))
                    .transpose()
            };
            match unit {
                TimeUnit::Second => {
                    scalar!(TimestampSecondBuilder, decode, staged)
                }
                TimeUnit::Millisecond => {
                    scalar!(TimestampMillisecondBuilder, decode, staged)
                }
                TimeUnit::Microsecond => {
                    scalar!(TimestampMicrosecondBuilder, decode, staged)
                }
                TimeUnit::Nanosecond => {
                    scalar!(TimestampNanosecondBuilder, decode, staged)
                }
            }
        }
        _ => {
            return Err(Error::unsupported_conversion(
                &format!("{} column {}", column.data_type(), field.name()),
                &data_type.to_string(),
            ));
        }
    })
}

pub(crate) struct RecordBatchCreator {
    simple_framing: bool,
    // A partial TTC row is replayed from its first cell when more bytes arrive.
    // Its already-appended prefix must still be read but must not be written twice.
    appended_columns: usize,
    rows: usize,
    ready: VecDeque<RecordBatch>,
    conversion_error: Option<Error>,
    schema: SchemaRef,
    builders: Vec<Box<dyn ColumnWriter>>,
}

impl RecordBatchCreator {
    /// Selects the cell framing for this fetch. Deferred values and arrays
    /// require the row decoder to complete the response.
    pub(crate) fn prepare_fetch(&mut self, columns: &[Metadata]) -> bool {
        self.simple_framing = true;
        for m in columns {
            if m.should_defer_value() || m.is_array() {
                return false;
            }
            if m.is_null_by_describe()
                || matches!(
                    m.db_type().ora_type_num,
                    constants::ORA_TYPE_NUM_ROWID
                        | constants::ORA_TYPE_NUM_UROWID
                        | constants::ORA_TYPE_NUM_LONG
                        | constants::ORA_TYPE_NUM_LONG_RAW
                )
            {
                self.simple_framing = false;
            }
        }
        true
    }

    pub(crate) fn decode_row(
        &mut self,
        resp: &mut Response,
        buf: &mut ReadBuffer,
        client: &Client,
        columns: &[Metadata],
        limit: usize,
    ) -> Result<(), Error> {
        if self.simple_framing {
            self.decode_cells::<true>(resp, buf, client, columns)?;
        } else {
            self.decode_cells::<false>(resp, buf, client, columns)?;
        }
        if self.conversion_error.is_none()
            && let Some(batch) = self.finish_row(limit)?
        {
            self.ready.push_back(batch);
        }
        Ok(())
    }
    fn decode_cells<const SIMPLE: bool>(
        &mut self,
        resp: &mut Response,
        buf: &mut ReadBuffer,
        client: &Client,
        columns: &[Metadata],
    ) -> Result<(), Error> {
        for (i, (writer, metadata)) in
            self.builders.iter_mut().zip(columns).enumerate()
        {
            let append =
                self.conversion_error.is_none() && i >= self.appended_columns;
            if (SIMPLE || !metadata.is_null_by_describe())
                && resp.is_duplicate_data(i)
            {
                if append {
                    writer.repeat();
                    self.appended_columns = i + 1;
                }
                continue;
            }
            let typ = metadata.db_type().ora_type_num;
            let bytes = if !SIMPLE && metadata.is_null_by_describe() {
                Cow::Borrowed(&[][..])
            } else if !SIMPLE && typ == constants::ORA_TYPE_NUM_ROWID {
                Cow::Owned(
                    crate::rowid::Rowid::read_optional(buf)?
                        .map(|r| r.to_string().into_bytes())
                        .unwrap_or_default(),
                )
            } else if !SIMPLE && typ == constants::ORA_TYPE_NUM_UROWID {
                Cow::Owned(
                    resp.deserialize_urowid(buf)?
                        .unwrap_or_default()
                        .into_bytes(),
                )
            } else {
                buf.read_bytes_with_length()?
            };
            if append {
                self.conversion_error =
                    writer.append_bytes(&bytes, client).err();
                self.appended_columns = i + 1;
            }
            if !SIMPLE && !metadata.is_null_by_describe() {
                buf.finish_long_column(typ)?;
            }
        }
        self.appended_columns = 0;
        Ok(())
    }

    fn finish_row(
        &mut self,
        limit: usize,
    ) -> Result<Option<RecordBatch>, Error> {
        self.rows += 1;
        (self.rows == limit).then(|| self.create_batch()).transpose()
    }

    fn add_row(&mut self, row: &DbRow) -> Result<(), Error> {
        for (index, builder) in self.builders.iter_mut().enumerate() {
            builder.append(ColumnData::Borrowed(row.get(index)?))?;
        }
        Ok(())
    }

    /// Creates the RecordBatch and returns it.
    fn create_batch(&mut self) -> Result<RecordBatch, Error> {
        self.rows = 0;
        let arrays: Vec<arrow_array::ArrayRef> =
            self.builders.iter_mut().map(|b| b.finish()).collect();
        Ok(RecordBatch::try_new(self.schema.clone(), arrays)?)
    }

    /// Creates a new structure for creating a RecordBatch
    fn new(schema: SchemaRef, columns: &[Metadata]) -> Result<Self, Error> {
        let builders = schema
            .fields()
            .iter()
            .zip(columns)
            .map(|(f, col)| column_writer(f, col))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            schema,
            builders,
            simple_framing: false,
            appended_columns: 0,
            rows: 0,
            ready: VecDeque::new(),
            conversion_error: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_partial_arrow_row() -> Result<(), Error> {
        fn decode_with_splits(splits: &[usize]) -> Result<RecordBatch, Error> {
            let columns = ["A", "B", "C", "D"].map(|name| {
                Metadata::new_scalar(name, crate::DB_TYPE_VARCHAR, 8)
            });
            let schema = Schema::new(
                columns
                    .iter()
                    .map(|col| Field::new(col.name(), DataType::Utf8, true))
                    .collect::<Vec<_>>(),
            );
            let mut creator =
                RecordBatchCreator::new(Arc::new(schema), &columns)?;
            assert!(creator.prepare_fetch(&columns));
            let client = Client::new(crate::Config::default(), String::new());
            let mut response = Response::new();
            let mut first = ReadBuffer::from_bytes(b"\x01a\x01b\x01c\x01d");
            creator.decode_row(
                &mut response,
                &mut first,
                &client,
                &columns,
                2,
            )?;

            // Repeat A from the first row. B is NULL, C is "xy" and D is "end".
            response.deserialize_bit_vector(&mut ReadBuffer::from_bytes(
                &[1, 4, 0b1110],
            ))?;
            let row = b"\x00\x02xy\x03end";
            let mut buf = ReadBuffer::from_bytes(&[]);
            response.save_buf_pos(&buf);
            let mut start = 0;
            for &end in splits {
                buf.add_bytes(&row[start..end]);
                let err = creator
                    .decode_row(&mut response, &mut buf, &client, &columns, 2)
                    .unwrap_err();
                assert!(err.is_out_of_data());
                response.restore_buf_pos(&mut buf);
                start = end;
            }
            buf.add_bytes(&row[start..]);
            creator.decode_row(
                &mut response,
                &mut buf,
                &client,
                &columns,
                2,
            )?;
            Ok(creator.ready.pop_front().expect("two complete rows"))
        }

        // Run out of bytes inside C, then inside D on the first replay.
        assert_eq!(decode_with_splits(&[3, 6])?, decode_with_splits(&[])?);
        Ok(())
    }
}
