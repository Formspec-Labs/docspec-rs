// Rust guideline compliant 2026-02-21
//! Integration tests for exact decimal SQL parameters and lossless typed SQL output transport.
//!
//! Validates `dr-rtdp` (exact decimal parameters, 0.10 trailing-zero scale, overflow refusal)
//! and `ddk-citj` (lossless serialization for decimals, non-finite floats, temporal, binary, nested).

use datafusion::{common::ScalarValue, prelude::SessionContext};
use docspec::{
    budget::Limits,
    job::JobSpec,
    owner_worker::sql_params::{normalize_incoming_parameters, prepare_sql_parameters},
};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

fn test_limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 32 << 20,
        max_batch_bytes: 4 << 20,
        batch_rows: 32,
        scratch_bytes: 32 << 20,
        ..Limits::default()
    }
}

async fn run_sql_query(sql: &str) -> Vec<Value> {
    let root = tempfile::tempdir().unwrap();
    let spec: JobSpec = serde_json::from_value(json!({
        "scratch": root.path(),
        "inputs": [],
        "steps": [],
        "outputs": [],
        "queries": [{"name": "q", "sql": sql}]
    }))
    .unwrap();
    spec.run(test_limits())
        .await
        .unwrap()
        .queries
        .remove(0)
        .data
        .as_array()
        .unwrap()
        .clone()
}

#[test]
fn exact_decimal_parameter_0_10_and_trailing_zeros_preserve_scale_and_type() {
    let mut raw_p = Map::new();
    raw_p.insert("rate".to_string(), json!({"$number": "0.10"}));
    raw_p.insert("zero".to_string(), json!({"$number": "0.00"}));
    raw_p.insert("milli".to_string(), json!({"$number": "0.100"}));
    raw_p.insert("exact_ledger".to_string(), json!({"$number": "12345.6700"}));
    raw_p.insert("negative".to_string(), json!({"$number": "-0.10"}));
    raw_p.insert("exp_num".to_string(), json!({"$number": "1.5e2"}));

    let (params, lexemes) = normalize_incoming_parameters(&raw_p, &Map::new()).unwrap();

    let sql = "SELECT :rate, :zero, :milli, :exact_ledger, :negative, :exp_num";
    let (rewritten, bound) =
        prepare_sql_parameters(sql, &params, &lexemes, None, None).unwrap();

    assert!(rewritten.starts_with("SELECT "));

    let bound_map: BTreeMap<String, ScalarValue> = bound.into_iter().collect();

    // 0.10 must bind as Decimal128 with precision=2, scale=2, value=10
    match bound_map.get("_ddk_p1").unwrap() {
        ScalarValue::Decimal128(Some(val), p, s) => {
            assert_eq!(*val, 10);
            assert_eq!(*p, 2);
            assert_eq!(*s, 2);
        }
        other => panic!("Expected Decimal128 for 0.10, got {other:?}"),
    }

    // 0.00 must bind as Decimal128 with precision=2, scale=2, value=0
    match bound_map.get("_ddk_p2").unwrap() {
        ScalarValue::Decimal128(Some(val), p, s) => {
            assert_eq!(*val, 0);
            assert_eq!(*p, 2);
            assert_eq!(*s, 2);
        }
        other => panic!("Expected Decimal128 for 0.00, got {other:?}"),
    }

    // 0.100 must bind as Decimal128 with precision=3, scale=3, value=100
    match bound_map.get("_ddk_p3").unwrap() {
        ScalarValue::Decimal128(Some(val), p, s) => {
            assert_eq!(*val, 100);
            assert_eq!(*p, 3);
            assert_eq!(*s, 3);
        }
        other => panic!("Expected Decimal128 for 0.100, got {other:?}"),
    }

    // 12345.6700 must bind as Decimal128 with precision=9, scale=4, value=123456700
    match bound_map.get("_ddk_p4").unwrap() {
        ScalarValue::Decimal128(Some(val), p, s) => {
            assert_eq!(*val, 123456700);
            assert_eq!(*p, 9);
            assert_eq!(*s, 4);
        }
        other => panic!("Expected Decimal128 for 12345.6700, got {other:?}"),
    }

    // -0.10 must bind as Decimal128 with precision=2, scale=2, value=-10
    match bound_map.get("_ddk_p5").unwrap() {
        ScalarValue::Decimal128(Some(val), p, s) => {
            assert_eq!(*val, -10);
            assert_eq!(*p, 2);
            assert_eq!(*s, 2);
        }
        other => panic!("Expected Decimal128 for -0.10, got {other:?}"),
    }

    // 1.5e2 has scientific exponent, so it binds as Float64
    match bound_map.get("_ddk_p6").unwrap() {
        ScalarValue::Float64(Some(f)) => {
            assert_eq!(*f, 150.0);
        }
        other => panic!("Expected Float64 for 1.5e2, got {other:?}"),
    }
}

#[test]
fn exact_decimal256_and_overflow_refusal() {
    // 50-digit fixed-point decimal (> 38 digits) binds as Decimal256
    let dec50 = "123456789012345678901234567890123456789012345.67890"; // 50 digits, scale 5
    let mut raw_p = Map::new();
    raw_p.insert("big_dec".to_string(), json!({"$number": dec50}));

    let (params, lexemes) = normalize_incoming_parameters(&raw_p, &Map::new()).unwrap();
    let sql = "SELECT :big_dec";
    let (_rewritten, bound) =
        prepare_sql_parameters(sql, &params, &lexemes, None, None).unwrap();

    let bound_map: BTreeMap<String, ScalarValue> = bound.into_iter().collect();
    match bound_map.get("_ddk_p1").unwrap() {
        ScalarValue::Decimal256(Some(_val), p, s) => {
            assert_eq!(*p, 50);
            assert_eq!(*s, 5);
        }
        other => panic!("Expected Decimal256 for 50-digit decimal, got {other:?}"),
    }

    // Decimal exceeding 76 digits (> Decimal256 capacity) must be refused with 400
    let dec80 = "1".repeat(70) + "." + &"2".repeat(10); // 80 digits
    let mut raw_over = Map::new();
    raw_over.insert("overflow".to_string(), json!({"$number": dec80}));
    let (params_over, lexemes_over) =
        normalize_incoming_parameters(&raw_over, &Map::new()).unwrap();
    let err = prepare_sql_parameters("SELECT :overflow", &params_over, &lexemes_over, None, None)
        .unwrap_err();
    assert_eq!(err.status, 400);
    assert_eq!(err.code, "invalid_parameters");
}

#[tokio::test]
async fn parameter_arithmetic_in_datafusion_preserves_exact_decimal_precision() {
    let mut raw_p = Map::new();
    raw_p.insert("a".to_string(), json!({"$number": "0.10"}));
    raw_p.insert("b".to_string(), json!({"$number": "0.20"}));

    let (params, lexemes) = normalize_incoming_parameters(&raw_p, &Map::new()).unwrap();
    let sql = "SELECT :a + :b AS sum_ab";
    let (rewritten, bound) =
        prepare_sql_parameters(sql, &params, &lexemes, None, None).unwrap();

    let ctx = SessionContext::new();
    let df = ctx
        .sql(&rewritten)
        .await
        .unwrap()
        .with_param_values(bound)
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    let col = batch.column(0);

    // Column type should be Decimal128
    match col.data_type() {
        arrow::datatypes::DataType::Decimal128(_p, s) => {
            assert_eq!(*s, 2);
            let dec_arr = col
                .as_any()
                .downcast_ref::<arrow::array::Decimal128Array>()
                .unwrap();
            assert_eq!(dec_arr.value(0), 30); // 0.30
        }
        other => panic!("Expected Decimal128 result, got {other:?}"),
    }
}

#[tokio::test]
async fn lossless_sql_query_output_non_finite_floats() {
    let rows = run_sql_query(
        "SELECT CAST('NaN' AS DOUBLE) AS nan_val, \
                CAST('Infinity' AS DOUBLE) AS pos_inf, \
                CAST('-Infinity' AS DOUBLE) AS neg_inf, \
                CAST(1.25 AS DOUBLE) AS finite_val",
    )
    .await;

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    assert_eq!(row["nan_val"], json!("NaN"));
    assert_eq!(row["pos_inf"], json!("Infinity"));
    assert_eq!(row["neg_inf"], json!("-Infinity"));
    assert_eq!(row["finite_val"], json!(1.25));
}

#[tokio::test]
async fn lossless_sql_query_output_decimals_preserving_trailing_zeros() {
    let rows = run_sql_query(
        "SELECT CAST('0.10' AS DECIMAL(10, 2)) AS dec_ten, \
                CAST('0.00' AS DECIMAL(10, 2)) AS dec_zero, \
                CAST('0.100' AS DECIMAL(10, 3)) AS dec_milli, \
                CAST('12345.6700' AS DECIMAL(18, 4)) AS dec_ledger, \
                CAST('0.10' AS DECIMAL(10, 2)) + CAST('0.20' AS DECIMAL(10, 2)) AS dec_sum",
    )
    .await;

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    assert_eq!(row["dec_ten"], json!({"$number": "0.10"}));
    assert_eq!(row["dec_zero"], json!({"$number": "0.00"}));
    assert_eq!(row["dec_milli"], json!({"$number": "0.100"}));
    assert_eq!(row["dec_ledger"], json!({"$number": "12345.6700"}));
    assert_eq!(row["dec_sum"], json!({"$number": "0.30"}));
}

#[tokio::test]
async fn lossless_sql_query_output_temporal_and_binary() {
    let rows = run_sql_query(
        "SELECT DATE '2026-11-14' AS date_val, \
                TIMESTAMP '2026-11-14 12:34:56.123456' AS ts_val, \
                arrow_cast('hello docspec', 'Binary') AS bin_val",
    )
    .await;

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    assert_eq!(row["date_val"], json!("2026-11-14"));
    // Timestamp formatted in UTC ISO string
    let ts_str = row["ts_val"].as_str().unwrap();
    assert!(ts_str.starts_with("2026-11-14T12:34:56"));

    // Binary formatted with exact tagged structure: {"type": "binary", "encoding": "base64", "value": ...}
    assert_eq!(
        row["bin_val"],
        json!({
            "type": "binary",
            "encoding": "base64",
            "value": "aGVsbG8gZG9jc3BlYw=="
        })
    );
}

#[tokio::test]
async fn lossless_sql_query_output_nested_structures() {
    let rows = run_sql_query(
        "SELECT make_array(1, 2, 3) AS int_arr, \
                make_array(CAST('0.10' AS DECIMAL(10, 2)), CAST('0.20' AS DECIMAL(10, 2))) AS dec_arr, \
                named_struct('id', 42, 'amount', CAST('99.99' AS DECIMAL(10, 2)), 'nan', CAST('NaN' AS DOUBLE)) AS st",
    )
    .await;

    assert_eq!(rows.len(), 1);
    let row = &rows[0];

    assert_eq!(row["int_arr"], json!([1, 2, 3]));
    assert_eq!(
        row["dec_arr"],
        json!([{"$number": "0.10"}, {"$number": "0.20"}])
    );
    assert_eq!(
        row["st"],
        json!({
            "id": 42,
            "amount": {"$number": "99.99"},
            "nan": "NaN"
        })
    );
}
