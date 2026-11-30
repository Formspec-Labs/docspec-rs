//! Generic SQL primitives have no archive identifiers or URL policy.
// Rust guideline compliant 2026-02-21
use arrow::datatypes::{DataType, Field, Schema};
use docspec::{budget::Limits, job::JobSpec};
use flate2::{Compression, write::GzEncoder};
use serde_json::{Value, json};
use std::io::Write;

fn limits() -> Limits {
    Limits {
        compute_threads: 2,
        memory_bytes: 32 << 20,
        max_batch_bytes: 4 << 20,
        batch_rows: 32,
        scratch_bytes: 32 << 20,
        ..Limits::default()
    }
}
async fn scalar(sql: &str) -> Value {
    let root = tempfile::tempdir().unwrap();
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"value","sql":sql}]})).unwrap();
    spec.run(limits()).await.unwrap().queries.remove(0).data
}

#[tokio::test]
async fn cumulative_scalar_output_fits_without_changing_the_byte_allowance() {
    let root = tempfile::tempdir().unwrap();
    let mut ceiling = limits();
    ceiling.batch_rows = 400;
    ceiling.max_batch_bytes = 1024;
    let queries = [
        (
            "many",
            r#"SELECT count(json_get_many(concat('{"a":"',repeat('x',64),'","id":',cast(value AS VARCHAR),'}'),'[["a"],["a"],["a"]]')) AS n FROM generate_series(1,128)"#,
            128,
        ),
        (
            "dates",
            "SELECT count(http_date(CASE WHEN value%2=0 THEN 'Thu, 01 Jan 1970 00:00:00 GMT' ELSE 'invalid' END)) AS n FROM generate_series(1,400)",
            200,
        ),
        (
            "canonical",
            "SELECT sum(length(json_canonical(concat('1e',cast(value % 2 AS VARCHAR))))) AS n FROM generate_series(1,400)",
            1400,
        ),
        (
            "conditional",
            "SELECT count(CASE WHEN value%2=0 THEN json_canonical(CASE WHEN value%2=0 THEN '{\"a\":1}' ELSE '{bad' END) END) AS n FROM generate_series(1,400)",
            200,
        ),
        (
            "variable",
            "SELECT sum(length(json_array(repeat('x',cast(value%3+1 AS BIGINT)*100)))) AS n FROM generate_series(1,120)",
            24480,
        ),
        (
            "filter",
            "SELECT count(*) AS n FROM generate_series(1,400) WHERE length(json_array(repeat('x',cast(value%3+1 AS BIGINT)*100)))>200",
            267,
        ),
        (
            "grouped",
            "SELECT sum(n) AS n FROM (SELECT json_canonical(concat('1e',cast(value%2 AS VARCHAR))) AS k,count(*) AS n FROM generate_series(1,400) GROUP BY k)",
            400,
        ),
        (
            "sort",
            "SELECT sum(value) AS n FROM (SELECT value FROM generate_series(1,120) ORDER BY json_array(repeat('x',cast(value AS BIGINT)*4)) DESC LIMIT 3)",
            357,
        ),
        (
            "join_filter",
            "SELECT count(*) AS n FROM generate_series(1,40) a JOIN generate_series(1,40) b ON a.value=b.value AND length(json_array(concat(cast(a.value AS VARCHAR),cast(b.value AS VARCHAR),repeat('x',64))))>0",
            40,
        ),
        (
            "window",
            "SELECT max(n) AS n FROM (SELECT sum(length(json_array(concat(cast(value AS VARCHAR),repeat('x',64))))) OVER () AS n FROM generate_series(1,40))",
            2791,
        ),
        (
            "parallel_sort",
            "SELECT sum(value) AS n FROM (SELECT value FROM (SELECT value FROM generate_series(1,60) UNION ALL SELECT value FROM generate_series(61,120)) ORDER BY json_array(repeat('x',cast(value AS BIGINT)*4)) DESC LIMIT 3)",
            357,
        ),
        (
            // A merged sort beneath another: each pair is fitted.
            "nested_sort",
            "SELECT sum(value) AS n FROM (SELECT value FROM (SELECT value FROM (SELECT value FROM (SELECT value FROM generate_series(1,60) UNION ALL SELECT value FROM generate_series(61,120)) ORDER BY json_array(repeat('x',cast(value AS BIGINT)*4)) DESC LIMIT 5) UNION ALL SELECT value FROM (SELECT value FROM (SELECT value FROM generate_series(121,180) UNION ALL SELECT value FROM generate_series(181,240)) ORDER BY json_array(repeat('x',cast(value AS BIGINT)*4)) ASC LIMIT 5)) ORDER BY json_array(repeat('x',cast(value AS BIGINT)*4)) DESC LIMIT 3)",
            372,
        ),
        (
            "window_lag",
            "SELECT sum(length(n)) AS n FROM (SELECT lag(json_array(concat(cast(value AS VARCHAR),repeat('x',64)))) OVER (ORDER BY value) AS n FROM generate_series(1,40))",
            2721,
        ),
        (
            "window_partition",
            "SELECT max(n) AS n FROM (SELECT count(*) OVER (PARTITION BY json_array(cast(value%2 AS VARCHAR))) AS n FROM generate_series(1,400))",
            200,
        ),
        (
            "window_filter",
            "SELECT max(n) AS n FROM (SELECT count(*) FILTER (WHERE length(json_array(concat(cast(value AS VARCHAR),repeat('x',64))))>0) OVER () AS n FROM generate_series(1,40))",
            40,
        ),
    ];
    for (name, sql, expected) in queries {
        let spec: JobSpec = serde_json::from_value(json!({"scratch":root.path().join(name),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":name,"sql":sql}]})).unwrap();
        assert_eq!(
            spec.run(ceiling.clone())
                .await
                .unwrap_or_else(|e| panic!("{name}: {e}"))
                .queries[0]
                .data,
            json!([{"n":expected}]),
            "{name}"
        );
    }
    for sql in [
        format!("SELECT json_array('{}') AS value", "x".repeat(2048)),
        format!(
            r#"SELECT json_get_many('{{"a":"{}"}}','[["a"],["a"],["a"]]') AS value"#,
            "x".repeat(512)
        ),
    ] {
        let spec: JobSpec = serde_json::from_value(json!({"scratch":root.path().join("single"),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"single","sql":sql}]})).unwrap();
        let error = spec.run(ceiling.clone()).await.unwrap_err().to_string();
        assert!(error.contains("function output"), "{error}");
    }
}

#[tokio::test]
async fn nested_loop_join_side_projections_fit_before_native_reader_admission() {
    use arrow::{array::Int64Array, record_batch::RecordBatch};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("ids.parquet");
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from_iter_values(1..=40))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&input).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let spec: JobSpec = serde_json::from_value(json!({"scratch":root.path().join("scratch"),"inputs":[{"kind":"parquet","name":"source","path":input}],"steps":[],"outputs":[],"queries":[{"name":"count","sql":"SELECT count(*) AS n FROM source a JOIN source b ON length(json_array(concat(cast(a.id AS VARCHAR),repeat('x',64)))) > b.id"}]})).unwrap();
    assert_eq!(
        spec.run(Limits {
            batch_rows: 40,
            max_batch_bytes: 1024,
            ..limits()
        })
        .await
        .unwrap()
        .queries[0]
            .data,
        json!([{"n":1600}])
    );
}

#[tokio::test]
async fn http_dates_are_nullable_utc_values_without_application_retry_policy() {
    let values = scalar(
        "SELECT id,cast(http_date(value) AS BIGINT) AS micros FROM (VALUES
        (1,'Sun, 06 Nov 1994 08:49:37 GMT'),
        (2,'Sunday, 06-Nov-94 08:49:37 GMT'),
        (3,'Sun Nov  6 08:49:37 1994'),
        (4,'Wed, 21 Oct 2026 07:28:00 GMT'),
        (5,cast(NULL AS VARCHAR)),(6,'not a date'),(7,'Thu, 06 Nov 1994 08:49:37 GMT'),
        (8,'Wed, 31 Feb 2026 00:00:00 GMT'),(9,'Wed, 31 Dec 1969 23:59:59 GMT'),
        (10,'Thu, 01 Jan 1970 00:00:00 GMT')) AS v(id,value) ORDER BY id",
    )
    .await;
    assert_eq!(
        values,
        json!([
        {"id":1,"micros":784111777000000i64},{"id":2,"micros":784111777000000i64},
        {"id":3,"micros":784111777000000i64},{"id":4,"micros":1792567680000000i64},
        {"id":5,"micros":null},{"id":6,"micros":null},{"id":7,"micros":null},
        {"id":8,"micros":null},{"id":9,"micros":null},{"id":10,"micros":0}])
    );
    for kind in ["Utf8", "LargeUtf8", "Utf8View"] {
        assert_eq!(scalar(&format!("SELECT cast(http_date(arrow_cast('Sun, 06 Nov 1994 08:49:37 GMT','{kind}')) AS BIGINT) AS micros")).await,
            json!([{"micros":784111777000000i64}]));
    }
    assert_eq!(
        scalar("SELECT arrow_typeof(http_date(cast(NULL AS VARCHAR))) AS kind").await,
        json!([{"kind":"Timestamp(µs, \"UTC\")"}])
    );
}

#[tokio::test]
async fn http_date_output_respects_the_shared_batch_allowance() {
    let root = tempfile::tempdir().unwrap();
    let mut ceiling = limits();
    ceiling.batch_rows = 400;
    ceiling.max_batch_bytes = 1024;
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],
        "queries":[{"name":"values","sql":"SELECT count(http_date(CASE WHEN value%2=0 THEN 'Thu, 01 Jan 1970 00:00:00 GMT' ELSE 'invalid' END)) AS n FROM generate_series(1,400)"}]})).unwrap();
    assert_eq!(
        spec.run(ceiling).await.unwrap().queries[0].data,
        json!([{"n":200}])
    );
}

#[tokio::test]
async fn compact_json_matches_authored_python_vectors() {
    let vectors: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/json-array.json")).unwrap();
    for vector in vectors {
        let values = scalar(&format!(
            "SELECT {} AS value",
            vector["expression"].as_str().unwrap()
        ))
        .await;
        assert_eq!(
            values[0]["value"], vector["expected"],
            "{}",
            vector["expression"]
        );
    }
    assert_eq!(
        scalar("SELECT json_get_str('{\"a\":\"raw fallback\"}','a') AS value").await[0]["value"],
        "raw fallback"
    );
}

#[tokio::test]
async fn string_and_filename_primitives_follow_their_golden_vectors() {
    let root = tempfile::tempdir().unwrap();
    let vectors: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/url-functions.json")).unwrap();
    let path = root.path().join("vectors.gz");
    let mut out = GzEncoder::new(std::fs::File::create(&path).unwrap(), Compression::fast());
    for (id, row) in vectors.iter().enumerate() {
        let mut row = row.clone();
        row["id"] = json!(id);
        writeln!(out, "{row}").unwrap();
    }
    out.finish().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("function", DataType::Utf8, true),
        Field::new("value", DataType::Utf8, true),
        Field::new("base", DataType::Utf8, true),
    ]);
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path().join("scratch"),"inputs":[{"kind":"json_lines","name":"vectors","files":[{"key":"golden","path":path}],"schema":schema}],"steps":[],"outputs":[],"queries":[{"name":"values","sql":"SELECT id,CASE function WHEN 'url_resolve' THEN url_resolve(value,base) WHEN 'uri_normalize_encoding' THEN uri_normalize_encoding(value) WHEN 'percent_decode_utf8' THEN percent_decode_utf8(value) WHEN 'url_filename' THEN url_filename(value) WHEN 'disposition_filename' THEN disposition_filename(value) END AS value FROM vectors ORDER BY id"}]})).unwrap();
    let result = spec.run(limits()).await.unwrap();
    for row in result.queries[0].data.as_array().unwrap() {
        let id = row["id"].as_u64().unwrap() as usize;
        assert_eq!(row["value"], vectors[id]["expected"], "{}", vectors[id]);
    }
}

#[tokio::test]
async fn pinned_whatwg_resolver_corpus_has_no_unrecorded_deviation() {
    let root = tempfile::tempdir().unwrap();
    let corpus: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/url/urltestdata.json")).unwrap();
    let cases = corpus
        .into_iter()
        .filter(Value::is_object)
        .collect::<Vec<_>>();
    let path = root.path().join("corpus.gz");
    let mut out = GzEncoder::new(std::fs::File::create(&path).unwrap(), Compression::fast());
    for (id, case) in cases.iter().enumerate() {
        writeln!(
            out,
            "{}",
            json!({"id":id,"input":case["input"],"base":case["base"]})
        )
        .unwrap();
    }
    out.finish().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("input", DataType::Utf8, true),
        Field::new("base", DataType::Utf8, true),
    ]);
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path().join("scratch"),"inputs":[{"kind":"json_lines","name":"cases","files":[{"key":"WHATWG corpus","path":path}],"schema":schema}],"steps":[],"outputs":[],"queries":[{"name":"resolved","sql":"SELECT id,url_resolve(input,base) AS value FROM cases"}]})).unwrap();
    let rows = spec.run(limits()).await.unwrap().queries.remove(0).data;
    assert_eq!(rows.as_array().unwrap().len(), cases.len());
    let ids = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_u64().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(ids.len(), cases.len());
    let known = include_str!("fixtures/url/expected_failures.txt")
        .lines()
        .collect::<Vec<_>>();
    let mut deviations = Vec::new();
    for row in rows.as_array().unwrap() {
        let case = &cases[row["id"].as_u64().unwrap() as usize];
        let expected = case.get("href").unwrap_or(&Value::Null);
        if &row["value"] != expected {
            let mut name = format!("<{}>", case["input"].as_str().unwrap().escape_default());
            if let Some(base) = case["base"].as_str() {
                name.push_str(&format!(" against <{}>", base.escape_default()));
            }
            assert!(
                known.contains(&name.as_str()),
                "unrecorded resolver deviation {name}: expected{expected},actual{}",
                row["value"]
            );
            deviations.push(name);
        }
    }
    eprintln!(
        "resolver corpus:{} cases; known upstream deviations:{} {:?}",
        cases.len(),
        deviations.len(),
        deviations
    );
}

#[tokio::test]
async fn json_output_expansion_and_unsupported_values_refuse() {
    let root = tempfile::tempdir().unwrap();
    let mut small = limits();
    small.max_batch_bytes = 16384;
    for sql in [
        format!("SELECT json_array('{}') AS value", "x".repeat(32768)),
        "SELECT json_array(cast('NaN' AS DOUBLE)) AS value".into(),
    ] {
        let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"value","sql":sql}]})).unwrap();
        let error = spec.run(small.clone()).await.unwrap_err().to_string();
        assert!(
            error.contains("function output") || error.contains("unsupported JSON"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn non_scalar_url_expansion_admits_retained_capacity_before_parsing() {
    use arrow::{array::StringArray, record_batch::RecordBatch};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("url.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Utf8,
        false,
    )]));
    let value = format!("https://example.test/{}", "é".repeat(300000));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![value]))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let spec: JobSpec = serde_json::from_value(json!({
        "scratch":root.path().join("scratch"),
        "inputs":[{"kind":"parquet","name":"urls","path":path}],
        "steps":[],"outputs":[],
        "queries":[{"name":"n","sql":"SELECT length(url_resolve(value,cast(NULL AS VARCHAR))) AS n FROM urls"}]
    })).unwrap();
    let mut small = limits();
    small.memory_bytes = 8 << 20;
    small.max_batch_bytes = 2 << 20;
    let error = spec.run(small).await.unwrap_err().to_string();
    assert!(error.contains("function output"), "{error}");
}

#[tokio::test]
async fn canonical_json_matches_python_sorted_compact_vectors() {
    let vectors: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/json-canonical.json")).unwrap();
    for vector in vectors {
        let literal = vector["input"].as_str().unwrap().replace('\'', "''");
        let actual = scalar(&format!("SELECT json_canonical('{literal}') AS value")).await;
        assert_eq!(
            actual[0]["value"], vector["expected"],
            "{}",
            vector["input"]
        );
    }
    assert_eq!(
        scalar("SELECT json_canonical(cast(NULL AS VARCHAR)) AS value").await[0]["value"],
        Value::Null
    );
    let root = tempfile::tempdir().unwrap();
    for sql in [
        "SELECT json_canonical('{bad') AS value",
        "SELECT json_canonical('[1e999]') AS value",
        "SELECT json_canonical('[NaN]') AS value",
    ] {
        let spec: JobSpec = serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"value","sql":sql}]})).unwrap();
        assert!(spec.run(limits()).await.is_err(), "{sql}");
    }
    let mut small = limits();
    small.memory_bytes = 1 << 20;
    let spec: JobSpec = serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"value","sql":"SELECT json_canonical(concat('[',repeat('0,',10000),'0]')) AS value"}]})).unwrap();
    let error = spec.run(small).await.unwrap_err().to_string();
    assert!(error.contains("function output"), "{error}");
}

#[tokio::test]
async fn canonical_cumulative_output_is_fitted_before_admission() {
    let root = tempfile::tempdir().unwrap();
    let mut ceiling = limits();
    ceiling.batch_rows = 400;
    ceiling.max_batch_bytes = 1024;
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"value","sql":"SELECT sum(length(json_canonical(concat('1e',cast(value % 2 AS VARCHAR))))) AS n FROM generate_series(1,400)"}]})).unwrap();
    assert_eq!(
        spec.run(ceiling).await.unwrap().queries[0].data,
        json!([{"n":1400}])
    );
}

#[tokio::test]
async fn json_many_accepts_per_row_paths_without_string_coercion() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("dynamic.jsonl");
    let rows = [
        json!({"id":1,"raw":r#"{"a":{"x":1e+02},"b":[0,2]}"#,"paths":r#"[["a","x"],["b",1],["missing"],["a","x"]]"#}),
        json!({"id":2,"raw":r#"{"a":null,"b":"é"}"#,"paths":r#"[["b"],["a"]]"#}),
        json!({"id":3,"raw":null,"paths":r#"[["a"],[-1],[null]]"#}),
        json!({"id":4,"raw":"invalid","paths":"[]"}),
        json!({"id":5,"raw":r#"{"a":7,"broken":!"#,"paths":r#"[["a"]]"#}),
    ];
    std::fs::write(
        &path,
        rows.iter()
            .map(|row| row.to_string() + "\n")
            .collect::<String>(),
    )
    .unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("raw", DataType::Utf8, true),
        Field::new("paths", DataType::Utf8, true),
    ]);
    let mut queries = Vec::new();
    for raw_type in ["Utf8", "LargeUtf8", "Utf8View"] {
        for path_type in ["Utf8", "LargeUtf8", "Utf8View"] {
            queries.push(json!({"name":format!("{raw_type}_{path_type}"),"sql":format!("SELECT id,json_get_many(arrow_cast(raw,'{raw_type}'),arrow_cast(paths,'{path_type}')) AS bundle FROM source ORDER BY id")}));
        }
    }
    queries.push(json!({"name":"scalar_raw","sql":"SELECT id,json_get_many('{\"a\":7}',paths) AS bundle FROM source WHERE id=5"}));
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path().join("scratch"),"inputs":[{"kind":"json_lines","name":"source","files":[{"key":"fixture","path":path}],"schema":schema}],"steps":[],"outputs":[],"queries":queries})).unwrap();
    let result = spec.run(limits()).await.unwrap();
    let expected = json!([{"id":1,"bundle":["1e+02","2",null,"1e+02"]},{"id":2,"bundle":["\"é\"","null"]},{"id":3,"bundle":[null,null,null]},{"id":4,"bundle":[]},{"id":5,"bundle":["7"]}]);
    for query in &result.queries[..9] {
        assert_eq!(query.data, expected, "{}", query.name);
    }
    assert_eq!(result.queries[9].data, json!([{"id":5,"bundle":["7"]}]));
}

#[tokio::test]
async fn json_many_dynamic_paths_fit_and_refuse_invalid_definitions() {
    let root = tempfile::tempdir().unwrap();
    let job = docspec::job::Job::new(
        Limits {
            max_batch_bytes: 1024,
            batch_rows: 400,
            ..limits()
        },
        root.path().join("scratch"),
    )
    .unwrap();
    let sql = r#"SELECT count(selected) AS n,sum(cardinality(selected)) AS slots FROM (SELECT json_get_many(concat('{"a":"',repeat('x',64),'","b":',cast(value AS VARCHAR),'}'),CASE WHEN value%2=0 THEN '[["a"],["a"],["b"]]' ELSE '[]' END) AS selected FROM generate_series(1,400))"#;
    let batches = job.sql(sql).await.unwrap().collect().await.unwrap();
    let n = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    let slots = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .unwrap();
    assert_eq!(n.value(0), 400);
    assert_eq!(slots.value(0), 600);
    for invalid in ["null", "{}", "[1]", "[[true]]", r#"[["a"],["a","b"]]"#] {
        let sql = format!(
            "SELECT json_get_many('{{}}',CASE WHEN value=1 THEN '[]' ELSE '{}' END) FROM generate_series(1,2)",
            invalid.replace('\'', "''")
        );
        let error = job
            .sql(&sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("JSON paths"), "{error}");
    }
}

#[tokio::test]
async fn json_many_dynamic_definitions_keep_null_and_single_row_refusals() {
    let root = tempfile::tempdir().unwrap();
    let job = docspec::job::Job::new(
        Limits {
            max_batch_bytes: 1024,
            max_metadata_bytes: 16 << 10,
            ..limits()
        },
        root.path().join("scratch"),
    )
    .unwrap();
    let error=job.sql("SELECT json_get_many('{}',CASE WHEN value=1 THEN '[]' ELSE cast(NULL AS VARCHAR) END) FROM generate_series(1,2)").await.unwrap().collect().await.unwrap_err();
    assert!(error.to_string().contains("JSON paths"), "{error}");
    for sql in [
        r#"SELECT json_get_many(concat('{"a":"',repeat('x',2000),'","id":',cast(value AS VARCHAR),'}'),CASE WHEN value=1 THEN '[["a"]]' ELSE '[]' END) FROM generate_series(1,1)"#,
        r#"SELECT json_get_many('{}',concat('[["',repeat('x',1024),cast(value AS VARCHAR),'"]]')) FROM generate_series(1,2)"#,
    ] {
        let error = job.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(
            matches!(
                error.find_root(),
                datafusion::error::DataFusionError::ResourcesExhausted(_)
            ),
            "{error}"
        );
    }
}

#[tokio::test]
async fn json_many_matches_independent_raw_getters_and_preserves_positions() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("rows.jsonl");
    let raw = [
        Some(r#"{"a":{"b": 1e+02, "c":"\u00e9"},"arr":[{"x":1},2],"null":null}"#),
        Some(r#"{"a":{"b":1},"a":{"b":2},"arr":false}"#),
        Some(r#"{"a":7,"a":{"b":2}}"#),
        Some(r#"{"a":{"b":1},"broken":!"#),
        Some(r#"{"broken":!,"a":{"b":1}}"#),
        Some(r#"{"a":{"b":1}}trailing"#),
        Some(r#"{"a":{"\u0062":"café","c":"ü"},"arr":[null],"null":null}"#),
        Some("null"),
        Some("[]"),
        Some("invalid"),
        None,
    ];
    let lines = raw
        .iter()
        .enumerate()
        .map(|(id, raw)| json!({"id":id,"raw":raw}).to_string() + "\n")
        .collect::<String>();
    std::fs::write(&path, lines).unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("raw", DataType::Utf8, true),
    ]);
    let sql = r#"SELECT id,actual IS NOT DISTINCT FROM expected AS agrees,array_length(actual) AS n FROM
        (SELECT id,json_get_many(raw,'[["a","b"],["a","c"],["arr",0],["null"],["missing"],["a","b"]]') AS actual,
        make_array(json_get_json(raw,'a','b'),json_get_json(raw,'a','c'),json_get_json(raw,'arr',0),
        json_get_json(raw,'null'),json_get_json(raw,'missing'),json_get_json(raw,'a','b')) AS expected FROM rows) ORDER BY id"#;
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path().join("scratch"),"inputs":[{"kind":"json_lines","name":"rows","files":[{"key":"authored","path":path}],"schema":schema}],"steps":[],"outputs":[],"queries":[{"name":"v","sql":sql}]})).unwrap();
    let rows = spec.run(limits()).await.unwrap().queries.remove(0).data;
    assert_eq!(rows.as_array().unwrap().len(), raw.len());
    assert!(
        rows.as_array()
            .unwrap()
            .iter()
            .all(|r| r["agrees"] == true && r["n"] == 6),
        "{rows}"
    );
    assert_eq!(
        scalar(r#"SELECT json_get_many('{"n": 1e+02}','[["n"]]')[1]='1e+02' AS lexical"#).await,
        json!([{"lexical":true}])
    );
    assert_eq!(
        scalar("SELECT cardinality(json_get_many('invalid','[]')) AS n").await,
        json!([{"n":0}])
    );
    assert_eq!(
        scalar("SELECT json_get_many('1 trailing','[[],[]]')[2]='1' AS exact").await,
        json!([{"exact":true}])
    );
    for kind in ["Utf8", "LargeUtf8", "Utf8View"] {
        assert_eq!(scalar(&format!(r#"SELECT json_get_many(arrow_cast('{{"a":1}}','{kind}'),'[["a"],[-1],[null]]')[1]='1' AS value"#)).await,json!([{"value":true}]));
    }
}
#[tokio::test]
async fn json_many_refuses_bad_or_overlapping_definitions_and_oversized_output() {
    let root = tempfile::tempdir().unwrap();
    for paths in ["null", "{}", "[1]", "[[true]]", r#"[["a"],["a","b"]]"#] {
        let sql = format!(
            "SELECT json_get_many('{{}}','{}') AS value",
            paths.replace('\'', "''")
        );
        let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"v","sql":sql}]})).unwrap();
        let error = spec.run(limits()).await.unwrap_err().to_string();
        assert!(error.contains("JSON paths"), "{error}");
    }
    let sql = r#"SELECT count(json_get_many(concat('{"a":"',repeat('x',64),'","id":',cast(value AS VARCHAR),'}'),'[["a"],["a"],["a"]]')) AS n FROM generate_series(1,128)"#;
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],"steps":[],"outputs":[],"queries":[{"name":"v","sql":sql}]})).unwrap();
    let result = spec
        .run(Limits {
            max_batch_bytes: 1024,
            batch_rows: 128,
            ..limits()
        })
        .await
        .unwrap();
    assert_eq!(result.queries[0].data, json!([{"n":128}]));
}

#[tokio::test]
async fn json_many_projects_small_fragments_from_the_largest_required_input() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.parquet");
    let prefix = r#"{"selected":{"value":1},"unused":""#;
    let suffix = "\"}";
    let required = 187_661_340usize;
    let raw = prefix.to_owned() + &"x".repeat(required - prefix.len() - suffix.len()) + suffix;
    assert_eq!(raw.len(), required);
    super::scalar::input(&path, &[(Some(1), Some(raw))]);
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path().join("scratch"),
        "inputs":[{"kind":"parquet","name":"source","path":path}],
        "steps":[{"name":"small","sql":r#"SELECT json_get_many(text,'[["selected"],["missing"]]') AS bundle FROM source"#,"materialize":true}],"outputs":[],
        "queries":[{"name":"value","sql":"SELECT json_get_int(bundle[1],'value') AS value,bundle[2] IS NULL AS missing FROM small"}]})).unwrap();
    let result = spec
        .run(Limits {
            memory_bytes: 2 << 30,
            ..limits()
        })
        .await
        .unwrap();
    assert_eq!(result.queries[0].data, json!([{"value":1,"missing":true}]));
}

#[tokio::test]
async fn json_many_keeps_literal_definitions_separate_and_reuses_one_projection() {
    let root = tempfile::tempdir().unwrap();
    let spec:JobSpec=serde_json::from_value(json!({"scratch":root.path(),"inputs":[],
        "steps":[{"name":"source","sql":r#"SELECT concat('{"a":',cast(value AS VARCHAR),',"b":2}') AS raw FROM generate_series(1,3)"#}],"outputs":[],
        "queries":[{"name":"values","sql":r#"SELECT json_get_int(json_get_many(raw,'[["a"]]')[1]) AS a,json_get_int(json_get_many(raw,'[["b"]]')[1]) AS b FROM source ORDER BY a"#},
        {"name":"plan","sql":r#"EXPLAIN SELECT json_get_many(raw,'[["a"],["b"]]')[1] AS a,json_get_many(raw,'[["a"],["b"]]')[2] AS b FROM source"#}]})).unwrap();
    let result = spec.run(limits()).await.unwrap();
    assert_eq!(
        result.queries[0].data,
        json!([{"a":1,"b":2},{"a":2,"b":2},{"a":3,"b":2}])
    );
    let plans = result.queries[1].data.as_array().unwrap();
    let physical = plans
        .iter()
        .find(|p| p["plan_type"] == "physical_plan")
        .unwrap()["plan"]
        .as_str()
        .unwrap();
    assert_eq!(physical.matches("json_get_many(").count(), 1, "{physical}");
}
#[tokio::test]
async fn json_many_matches_deep_paths_without_recursive_trie_walking() {
    let depth = 400;
    let raw = r#"{"a":"#.repeat(depth) + "1" + &"}".repeat(depth);
    let paths = serde_json::to_string(&vec![vec!["a"; depth]]).unwrap();
    let independent = std::iter::repeat_n("'a'", depth)
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT json_get_many('{raw}','{paths}')[1] IS NOT DISTINCT FROM json_get_json('{raw}',{independent}) AS agrees"
    );
    assert_eq!(scalar(&sql).await, json!([{"agrees":true}]));
}

#[tokio::test]
async fn json_many_preserves_independent_skip_limits_across_requested_branches() {
    for depth in [198, 199, 200, 201, 205] {
        let nested = r#"{"a":"#.repeat(depth) + "1" + &"}".repeat(depth);
        let raw = format!(r#"{{"nested":{nested},"later":7}}"#);
        let mut deep = vec![json!("nested")];
        deep.extend(std::iter::repeat_n(json!("a"), depth));
        let paths = serde_json::to_string(&vec![deep, vec![json!("later")]]).unwrap();
        let sql = format!(
            "SELECT json_get_many('{raw}','{paths}')[1]='1' AS deep_ok,json_get_many('{raw}','{paths}')[2] IS NOT DISTINCT FROM json_get_json('{raw}','later') AS agrees"
        );
        assert_eq!(
            scalar(&sql).await,
            json!([{"deep_ok":true,"agrees":true}]),
            "depth{depth}"
        );
        let sql = format!(
            r#"SELECT json_get_many('{raw}','[["nested"],["later"]]')[1] IS NOT DISTINCT FROM json_get_json('{raw}','nested') AS nested_ok,json_get_many('{raw}','[["nested"],["later"]]')[2] IS NOT DISTINCT FROM json_get_json('{raw}','later') AS agrees"#
        );
        assert_eq!(
            scalar(&sql).await,
            json!([{"nested_ok":true,"agrees":true}]),
            "depth{depth}"
        );
    }
}

#[tokio::test]
async fn iri_encode_and_nquad_escape_handle_utf8_controls_and_string_representations() {
    let encoded = scalar(
        "SELECT
            iri_encode('Az09-._~') AS unreserved,
            iri_encode('hello world/a?b=c#d') AS reserved,
            iri_encode('café/λ') AS utf8_multibyte,
            iri_encode(CAST(NULL AS VARCHAR)) AS null_val",
    )
    .await;
    assert_eq!(
        encoded,
        json!([{
            "unreserved": "Az09-._~",
            "reserved": "hello%20world%2Fa%3Fb%3Dc%23d",
            "utf8_multibyte": "caf%C3%A9%2F%CE%BB",
            "null_val": null
        }])
    );

    let escaped = scalar(
        "SELECT
            nquad_escape('plain text café 🚀') AS passthrough,
            nquad_escape(concat('a', chr(92), 'b\"c', chr(10), 'd', chr(13), 'e', chr(9), 'f', chr(8), 'g', chr(12), 'h')) AS named_escapes,
            nquad_escape(concat(chr(0), chr(31), chr(127))) AS control_hex,
            nquad_escape(CAST(NULL AS VARCHAR)) AS null_val",
    )
    .await;
    assert_eq!(
        escaped,
        json!([{
            "passthrough": "plain text café 🚀",
            "named_escapes": "a\\\\b\\\"c\\nd\\re\\tf\\bg\\fh",
            "control_hex": "\\u0000\\u001F\\u007F",
            "null_val": null
        }])
    );

    for kind in ["Utf8", "LargeUtf8", "Utf8View"] {
        let res = scalar(&format!(
            "SELECT
                iri_encode(arrow_cast('a b/c', '{kind}')) AS iri,
                nquad_escape(arrow_cast('x\"y', '{kind}')) AS nq"
        ))
        .await;
        assert_eq!(
            res,
            json!([{"iri": "a%20b%2Fc", "nq": "x\\\"y"}]),
            "representation {kind}"
        );
    }
}
