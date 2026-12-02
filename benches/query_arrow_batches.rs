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

use std::{hint::black_box, sync::Arc};

use arrow_array::{
    Array, BinaryArray, BooleanArray, Decimal128Array, Decimal256Array,
    Float32Array, Float64Array, Int32Array, Int64Array, LargeStringArray,
    StringArray, TimestampMicrosecondArray, TimestampSecondArray, UInt64Array,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use oracledb::BindParameters;

#[path = "../examples/common/mod.rs"]
mod common;

fn query_arrow_batches(c: &mut Criterion) {
    const ROWS: usize = 8192;
    const BATCH: usize = 1024;

    let conn =
        oracledb::connect(common::get_sample_config().unwrap()).unwrap();
    let mut group = c.benchmark_group("query_arrow_batches");
    group.throughput(Throughput::Elements(ROWS as u64));
    let mut bench = |name: &str,
                     expr: &str,
                     requested: Option<DataType>,
                     check: fn(&dyn Array, usize, usize)| {
        let sql =
            format!("select {expr} from dual connect by level <= {ROWS}");
        let schema = requested
            .map(|ty| Arc::new(Schema::new(vec![Field::new("V", ty, true)])));
        let query = || {
            let mut statement = conn
                .statement(&sql)?
                .prefetch_rows(0)
                .fetch_array_size(BATCH as u32)
                .arrow_batch_size(BATCH);
            if let Some(schema) = &schema {
                statement =
                    statement.with_requested_schema(Arc::clone(schema));
            }
            statement.build()?.query_arrow_batches(BindParameters::default())
        };

        // Check the type and both ends of each batch outside timing.
        let mut rows = 0;
        for batch in query().unwrap() {
            let batch = batch.unwrap();
            assert_eq!(batch.num_rows(), BATCH);
            let column = batch.column(0);
            assert_eq!(column.null_count(), 0);
            for i in [0, BATCH - 1] {
                check(column.as_ref(), i, rows + i + 1);
            }
            rows += BATCH;
        }
        assert_eq!(rows, ROWS);

        // Include statement setup, execution, fetch and batch destruction.
        group.bench_function(name, |b| {
            b.iter(|| {
                for batch in query().unwrap() {
                    black_box(batch.unwrap());
                }
            })
        });
    };

    // Pair each SQL projection with its expected Arrow array and value at LEVEL n.
    macro_rules! values {
        ($array:ty, |$n:ident| $expected:expr) => {
            |array: &dyn Array, i: usize, $n: usize| {
                let values = array.as_any().downcast_ref::<$array>().unwrap();
                assert_eq!(values.value(i), $expected);
            }
        };
    }
    bench(
        "varchar2",
        "lpad(to_char(level, 'FM99999'), 64, 'x')",
        None,
        values!(StringArray, |n| format!("{n:x>64}")),
    );
    bench(
        "int32",
        "cast(level as number(9,0))",
        None,
        values!(Int32Array, |n| n as i32),
    );
    bench(
        "int64",
        "cast(level as number(18,0))",
        None,
        values!(Int64Array, |n| n as i64),
    );
    bench(
        "raw16",
        "hextoraw(lpad(to_char(level, 'FMXXXX'), 32, '0'))",
        None,
        values!(BinaryArray, |n| (n as u128).to_be_bytes()),
    );
    bench(
        "decimal128",
        "cast(level / 100 as number(12,2))",
        None,
        |array, i, n| {
            let decimals =
                array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            assert_eq!(decimals.scale(), 2);
            assert_eq!(decimals.value(i), n as i128);
        },
    );

    bench(
        "number_uint64",
        "10000000000000000000 + level",
        Some(DataType::UInt64),
        values!(UInt64Array, |n| 10_000_000_000_000_000_000u64 + n as u64),
    );
    bench(
        "number_float64",
        "level / 8",
        Some(DataType::Float64),
        values!(Float64Array, |n| n as f64 / 8.0),
    );
    bench(
        "number_large_utf8",
        "level / 10",
        Some(DataType::LargeUtf8),
        values!(LargeStringArray, |n| (n as f64 / 10.0).to_string()),
    );
    bench(
        "decimal256",
        "level * 1e40",
        Some(DataType::Decimal256(50, 0)),
        values!(Decimal256Array, |n| i256::from_i128(n as i128)
            * i256::from_i128(10).checked_pow(40).unwrap()),
    );
    bench(
        "binary_float",
        "cast(level / 8 as binary_float)",
        None,
        values!(Float32Array, |n| n as f32 / 8.0),
    );
    bench(
        "binary_double",
        "cast(level / 8 as binary_double)",
        None,
        values!(Float64Array, |n| n as f64 / 8.0),
    );
    bench(
        "boolean",
        "mod(level, 2) = 0",
        None,
        values!(BooleanArray, |n| n.is_multiple_of(2)),
    );
    bench(
        "nvarchar2",
        "to_nchar('東京') || to_nchar(level, 'FM99999')",
        None,
        values!(StringArray, |n| format!("東京{n}")),
    );
    bench(
        "date",
        "date '1970-01-01' + level",
        None,
        values!(TimestampSecondArray, |n| n as i64 * 86400),
    );
    bench(
        "timestamp",
        "cast(timestamp '1970-01-01 00:00:00.123456' + numtodsinterval(level,'SECOND') as timestamp(6))",
        None,
        values!(TimestampMicrosecondArray, |n| n as i64 * 1_000_000 + 123_456),
    );
    bench(
        "timestamp_ltz",
        "cast(timestamp '1970-01-01 03:00:00.123456 +03:00' + numtodsinterval(level,'SECOND') as timestamp(6) with local time zone)",
        None,
        |array, i, n| {
            assert_eq!(
                array.data_type(),
                &DataType::Timestamp(
                    arrow_schema::TimeUnit::Microsecond,
                    Some("UTC".into())
                )
            );
            assert_eq!(
                array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(i),
                n as i64 * 1_000_000 + 123_456
            );
        },
    );
    // The slot cycles through one base-64 digit of the physical row identifier.
    let rowid = values!(StringArray, |n| format!(
        "AAAAABAABAAAAABAA{}",
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
            [n % 64] as char
    ));
    bench(
        "rowid",
        "dbms_rowid.rowid_create(1, 1, 1, 1, mod(level, 64))",
        None,
        rowid,
    );
    bench(
        "urowid",
        "cast(dbms_rowid.rowid_create(1, 1, 1, 1, mod(level, 64)) as urowid)",
        None,
        rowid,
    );
    group.finish();
}

criterion_group!(benches, query_arrow_batches);
criterion_main!(benches);
