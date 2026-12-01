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
    client::Client, db_value::DbValue, read_buffer::ReadBuffer,
    statement::CachedStatement,
};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_array::builder::ArrayBuilder;
use arrow_array::builder::make_builder;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Decimal128Builder, Decimal256Builder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder,
    Int64Builder, LargeBinaryBuilder, LargeStringBuilder, StringBuilder,
    TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder, TimestampSecondBuilder, UInt8Builder,
    UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow_array::types::{
    Decimal128Type, Decimal256Type, validate_decimal_precision_and_scale,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};

use super::number::NumberWriter;
use super::varchar::VarcharWriter;
use crate::FromDbValue;
use crate::bind_params::BindParameters;
use crate::constants;
use crate::error::Error;
use crate::metadata::Metadata;
use crate::ora_type::OracleNumber;
use crate::ora_type::OracleTimestamp;
use crate::response::Response;
use crate::row::ColumnData;
use crate::row::DbRow;
use crate::statement::Statement;
use arrow_array::types::Int32Type;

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
    column_info: Arc<Vec<Metadata>>,
    creator: RecordBatchCreator,
    last_row: Option<DbRow>,
    end_of_fetch: bool,
}

impl<'params> ArrowBatchReader<'params> {
    /// Fills an output batch with fetched rows. There are three possibilities
    /// for how output batches are determined:
    ///     - all rows from all inputs are placed in one batch
    ///     - all rows from one input are placed in one batch
    ///     - rows from all inputs are split into chunks corresponding to the
    ///       specified batch size
    fn get_next_batch(
        &mut self,
        single_batch: bool,
    ) -> Result<RecordBatch, Error> {
        let limit = if single_batch {
            usize::MAX
        } else {
            self.statement.options().arrow_batch_size()
        };
        loop {
            if let Some(batch) = self.creator.ready.pop_front() {
                return Ok(batch);
            }
            if let Some(error) = self.creator.conversion_error.take() {
                return Err(error);
            }
            for row in self.pending_rows.by_ref() {
                self.creator.add_row(&row)?;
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
                self.creator.previous.clear();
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
            if self.end_of_fetch {
                self.last_row = None;
            } else {
                self.last_row = rows.last().cloned();
            }
            self.pending_rows = rows.into_iter();
        }
    }

    /// Collects all responses into one batch without concatenating arrays.
    pub(crate) fn into_single_batch(mut self) -> Result<RecordBatch, Error> {
        self.get_next_batch(true)
    }

    /// Executes the first set of parameters and determines the schema.
    pub(crate) fn new(
        mut statement: Statement,
        params: BindParameters<'params>,
    ) -> Result<Self, Error> {
        let response =
            statement.get_execute_response(params.slice(0, 1), false)?;
        let column_info = Arc::new(statement.out_metadata().to_vec());
        let schema = if let Some(schema) =
            statement.options().requested_schema()
        {
            if schema.fields().len() != column_info.len() {
                return Err(Error::wrong_arrow_schema_length(
                    schema.fields().len(),
                    column_info.len(),
                ));
            }
            for (column, field) in column_info.iter().zip(schema.fields()) {
                validate_fetch_type(column, field)?;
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
            pending_rows: Vec::new().into_iter(),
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
            match self.get_next_batch(false) {
                Ok(batch) => (batch.num_rows() != 0).then_some(Ok(batch)),
                Err(error) => {
                    self.pending_rows = Vec::new().into_iter();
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

/// Validates that an Oracle result column supports the requested Arrow type.
fn validate_fetch_type(column: &Metadata, field: &Field) -> Result<(), Error> {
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
    let db_type = column.db_type();
    let is_compatible = if db_type == crate::DB_TYPE_NUMBER {
        matches!(
            data_type,
            DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Float32
                | DataType::Float64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Utf8
                | DataType::LargeUtf8
        )
    } else if db_type.is_binary_type() {
        matches!(data_type, DataType::Binary | DataType::LargeBinary)
    } else if db_type == crate::DB_TYPE_BOOLEAN {
        matches!(data_type, DataType::Boolean)
    } else if db_type.is_date_type() {
        matches!(data_type, DataType::Timestamp(_, _))
    } else if db_type.is_string_type() {
        matches!(data_type, DataType::Utf8 | DataType::LargeUtf8)
    } else if db_type == crate::DB_TYPE_BINARY_FLOAT {
        matches!(data_type, DataType::Float32)
    } else if db_type == crate::DB_TYPE_BINARY_DOUBLE {
        matches!(data_type, DataType::Float64)
    } else {
        false
    };
    if is_compatible {
        Ok(())
    } else {
        Err(Error::unsupported_conversion(
            &format!("{} column {}", column.data_type(), field.name()),
            &data_type.to_string(),
        ))
    }
}

pub(super) trait WireWriter {
    fn append_bytes(&mut self, bytes: &[u8]) -> Result<(), Error>;
    fn repeat(&mut self);
}

/// A typed builder and its conversion, selected once for each output field.
pub(super) trait ColumnWriter: Send + Sync {
    fn wire_writer(&mut self) -> Option<&mut dyn WireWriter> {
        None
    }
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error>;
    fn finish(&mut self) -> ArrayRef;
}

struct TypedWriter<B, F> {
    builder: B,
    append_value: F,
}

impl<B, F> ColumnWriter for TypedWriter<B, F>
where
    B: ArrayBuilder,
    F: Fn(&mut B, ColumnData<'_>) -> Result<(), Error> + Send + Sync,
{
    fn append(&mut self, value: ColumnData<'_>) -> Result<(), Error> {
        (self.append_value)(&mut self.builder, value)
    }

    fn finish(&mut self) -> ArrayRef {
        self.builder.finish()
    }
}

fn column_writer(
    data_type: &DataType,
    column: &Metadata,
) -> Result<Box<dyn ColumnWriter>, Error> {
    macro_rules! writer {
        ($builder:ty, $input:ty) => {
            writer!($builder, $input, |value| Ok::<_, Error>(value))
        };
        ($builder:ty, $input:ty, $convert:expr) => {{
            let builder = make_builder(data_type, 0)
                .into_box_any()
                .downcast::<$builder>()
                .unwrap();
            Box::new(TypedWriter {
                builder: *builder,
                append_value:
                    move |builder: &mut $builder, value: ColumnData<'_>| {
                        let value = Option::<$input>::from_db_value(value)?;
                        builder
                            .append_option(value.map($convert).transpose()?);
                        Ok(())
                    },
            })
        }};
    }
    Ok(match *data_type {
        DataType::Boolean => writer!(BooleanBuilder, bool),
        DataType::Binary => writer!(BinaryBuilder, &[u8]),
        DataType::LargeBinary => writer!(LargeBinaryBuilder, &[u8]),
        DataType::Utf8
            if column.db_type() == crate::DB_TYPE_VARCHAR
                && !column.is_array() =>
        {
            Box::new(VarcharWriter::new())
        }
        DataType::Utf8 => writer!(StringBuilder, Cow<'_, str>),
        DataType::LargeUtf8 => writer!(LargeStringBuilder, Cow<'_, str>),
        DataType::Int8 => writer!(Int8Builder, i8),
        DataType::Int16 => writer!(Int16Builder, i16),
        DataType::Int32 => Box::new(NumberWriter::<Int32Type> {
            builder: Int32Builder::with_capacity(0),
            options: (),
            previous: None,
        }),
        DataType::Int64 => writer!(Int64Builder, i64),
        DataType::UInt8 => writer!(UInt8Builder, u8),
        DataType::UInt16 => writer!(UInt16Builder, u16),
        DataType::UInt32 => writer!(UInt32Builder, u32),
        DataType::UInt64 => writer!(UInt64Builder, u64),
        DataType::Float32 => writer!(Float32Builder, f32),
        DataType::Float64 => writer!(Float64Builder, f64),
        DataType::Decimal128(p, s) => {
            Box::new(NumberWriter::<Decimal128Type> {
                builder: Decimal128Builder::with_capacity(0)
                    .with_data_type(data_type.clone()),
                options: (p, s),
                previous: None,
            })
        }
        DataType::Decimal256(p, s) => {
            writer!(Decimal256Builder, OracleNumber, |v| v.as_decimal256(p, s))
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                writer!(TimestampSecondBuilder, OracleTimestamp, |v| v
                    .to_timestamp(unit))
            }
            TimeUnit::Millisecond => {
                writer!(TimestampMillisecondBuilder, OracleTimestamp, |v| v
                    .to_timestamp(unit))
            }
            TimeUnit::Microsecond => {
                writer!(TimestampMicrosecondBuilder, OracleTimestamp, |v| v
                    .to_timestamp(unit))
            }
            TimeUnit::Nanosecond => {
                writer!(TimestampNanosecondBuilder, OracleTimestamp, |v| v
                    .to_timestamp(unit))
            }
        },
        _ => return Err(Error::unsupported_arrow_type(data_type.to_string())),
    })
}

pub(crate) struct RecordBatchCreator {
    // Oracle may omit a field equal to the previous row, even across fetches.
    previous: Vec<Option<DbValue>>,
    rows: usize,
    ready: VecDeque<RecordBatch>,
    conversion_error: Option<Error>,
    schema: SchemaRef,
    builders: Vec<Box<dyn ColumnWriter>>,
}

impl RecordBatchCreator {
    pub(crate) fn start_fetch(&mut self, previous: Option<DbRow>) {
        if let Some(row) = previous {
            self.previous = row.into_values();
        }
        self.previous.resize_with(self.builders.len(), || None);
    }

    pub(crate) fn decode_row(
        &mut self,
        resp: &mut Response,
        buf: &mut ReadBuffer,
        client: &Client,
        statement: &CachedStatement,
        limit: usize,
    ) -> Result<(), Error> {
        for (i, ((slot, writer), metadata)) in self
            .previous
            .iter_mut()
            .zip(&mut self.builders)
            .zip(statement.out_metadata())
            .enumerate()
        {
            if let Some(wire) = writer.wire_writer() {
                let bytes = if metadata.is_null_by_describe() {
                    Some(Cow::Borrowed(&[][..]))
                } else if resp.is_duplicate_data(i) {
                    None
                } else {
                    Some(buf.read_bytes_with_length()?)
                };
                if self.conversion_error.is_none() {
                    if let Some(bytes) = bytes {
                        self.conversion_error =
                            wire.append_bytes(&bytes).err();
                    } else {
                        wire.repeat();
                    }
                }
                continue;
            }
            if metadata.is_null_by_describe() {
                *slot = None;
            } else if !resp.is_duplicate_data(i) {
                *slot = DbValue::read_column(
                    resp, buf, client, statement, metadata, true,
                )?;
            }
            // Drain the response on conversion failure so the connection stays usable.
            if self.conversion_error.is_none() {
                self.conversion_error =
                    writer.append(ColumnData::Borrowed(slot)).err();
            }
        }
        if self.conversion_error.is_none()
            && let Some(batch) = self.finish_row(limit)?
        {
            self.ready.push_back(batch);
        }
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
            .map(|(f, col)| column_writer(f.data_type(), col))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            schema,
            builders,
            previous: Vec::new(),
            rows: 0,
            ready: VecDeque::new(),
            conversion_error: None,
        })
    }
}
