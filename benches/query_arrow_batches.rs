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

use std::hint::black_box;

use arrow_array::{
    BinaryArray, Decimal128Array, Int32Array, Int64Array, StringArray,
};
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
    for (name, expr) in [
        ("varchar2", "lpad(to_char(level, 'FM99999'), 64, 'x')"),
        ("int32", "cast(level as number(9,0))"),
        ("int64", "cast(level as number(18,0))"),
        ("raw16", "hextoraw(lpad(to_char(level, 'FMXXXX'), 32, '0'))"),
        ("decimal128", "cast(level / 100 as number(12,2))"),
    ] {
        let sql =
            format!("select {expr} from dual connect by level <= {ROWS}");
        let query = || {
            conn.statement(&sql)?
                .prefetch_rows(0)
                .fetch_array_size(BATCH as u32)
                .arrow_batch_size(BATCH)
                .build()?
                .query_arrow_batches(BindParameters::default())
        };

        // Check the shape and a value in every batch before timing.
        let mut rows = 0;
        for batch in query().unwrap() {
            let batch = batch.unwrap();
            assert_eq!(batch.num_rows(), BATCH);
            let column = batch.column(0).as_any();
            if let Some(text) = column.downcast_ref::<StringArray>() {
                assert_eq!(name, "varchar2");
                assert_eq!(text.value(0), format!("{:x>64}", rows + 1));
            } else if let Some(ints) = column.downcast_ref::<Int32Array>() {
                assert_eq!(name, "int32");
                assert_eq!(ints.value(0), (rows + 1) as i32);
            } else if let Some(ints) = column.downcast_ref::<Int64Array>() {
                assert_eq!(name, "int64");
                assert_eq!(ints.value(0), (rows + 1) as i64);
            } else if let Some(raw) = column.downcast_ref::<BinaryArray>() {
                assert_eq!(name, "raw16");
                assert_eq!(raw.value(0), ((rows + 1) as u128).to_be_bytes());
            } else {
                assert_eq!(name, "decimal128");
                let numbers =
                    column.downcast_ref::<Decimal128Array>().unwrap();
                assert_eq!(numbers.scale(), 2);
                assert_eq!(numbers.value(0), (rows + 1) as i128);
            }
            rows += batch.num_rows();
        }
        assert_eq!(rows, ROWS);

        // Include statement setup, execution, fetch and batch destruction.
        // Connection setup and the validation scan above are outside timing.
        group.bench_function(name, |b| {
            b.iter(|| {
                for batch in query().unwrap() {
                    black_box(batch.unwrap());
                }
            })
        });
    }
    group.finish();
}

criterion_group!(benches, query_arrow_batches);
criterion_main!(benches);
