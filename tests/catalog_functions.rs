//! Catalog functions run as steps and inside SQL, and each broken promise is refused.
// Rust guideline compliant 2026-02-21
use docspec::{
    budget::Limits,
    job::{JobResult, JobSpec, PrepareJobSpec, test_catalog},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::Path;

fn limits(threads: usize) -> Limits {
    Limits {
        compute_threads: threads,
        memory_bytes: 256 << 20,
        max_batch_bytes: 8 << 20,
        batch_rows: 1000,
        scratch_bytes: 64 << 20,
        ..Limits::default()
    }
}

fn write(catalog: &Path, entry: &Value) {
    let folder = catalog.join(entry["name"].as_str().unwrap());
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("function.json"), entry.to_string()).unwrap();
}

fn numbers(column: &str) -> Value {
    json!([{"name": column, "type": "Int64"}])
}

/// A table function answered by `task` of the example program.
fn table(name: &str, task: &str) -> Value {
    json!({"name": name, "version": "1", "kind": "table",
        "command": [env!("CARGO_BIN_EXE_rust_function"), task],
        "inputs": {"numbers": numbers("n")}, "returns": numbers("doubled")})
}

/// A scalar function answered by `task` of the example program.
fn scalar(name: &str, task: &str) -> Value {
    json!({"name": name, "version": "1", "kind": "scalar",
        "command": [env!("CARGO_BIN_EXE_rust_function"), task],
        "arguments": numbers("n"), "returns": "Int64"})
}

fn expression(name: &str, sql: &str) -> Value {
    json!({"name": name, "version": "1", "kind": "scalar", "expression": sql,
        "arguments": numbers("n"), "returns": "Int64"})
}

fn job(root: &Path, steps: &Value, query: &str) -> JobSpec {
    serde_json::from_value(json!({
        "scratch": root.join("scratch"), "functions": [{"path": root.join("catalog")}],
        "inputs": [], "steps": steps, "outputs": [], "queries": [{"name": "result", "sql": query}]
    }))
    .unwrap()
}

fn call(function: &str) -> Value {
    json!([{"name": "step", "function": {"name": function,
        "inputs": {"numbers": "SELECT value AS n FROM generate_series(1, 3) AS t(value)"}}}])
}

async fn refusal(root: &Path, steps: &Value, query: &str) -> (&'static str, String) {
    let failure = job(root, steps, query).run(limits(2)).await.unwrap_err();
    (failure.error.code(), failure.error.message().to_owned())
}

fn used(result: &JobResult) -> Vec<(&str, &[String], &[String])> {
    result
        .functions
        .iter()
        .map(|f| (f.name.as_str(), f.steps.as_slice(), f.queries.as_slice()))
        .collect()
}

#[tokio::test]
async fn a_program_step_feeds_later_sql_and_its_code_is_recorded() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    write(&catalog, &table("double_table", "double-table"));
    write(&catalog, &table("unused", "crash"));
    let mut steps = call("double_table");
    steps[0]["function"]["parameters"] = json!({"factor": 3});
    let result = job(
        root.path(),
        &steps,
        "SELECT doubled + 1 AS n FROM step ORDER BY n",
    )
    .run(limits(2))
    .await
    .unwrap();
    assert_eq!(result.queries[0].data, json!([{"n":4},{"n":7},{"n":10}]));
    assert_eq!(
        used(&result),
        [("double_table", &["step".to_owned()][..], &[][..])]
    );
    // Anyone can recompute the fingerprint with `sha256sum`.
    let entry = std::fs::read(catalog.join("double_table/function.json")).unwrap();
    let line = format!("{:x}  function.json\n", Sha256::digest(entry));
    assert_eq!(
        result.functions[0].sha256,
        format!("{:x}", Sha256::digest(line))
    );
    let left = std::fs::read_dir(root.path().join("scratch"))
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with("docspec-function")
        })
        .count();
    assert_eq!(left, 0, "function work folders must not outlive the job");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_program_gives_the_same_rows_with_one_or_several_workers() {
    let root = tempfile::tempdir().unwrap();
    write(&root.path().join("catalog"), &scalar("double", "double"));
    let steps = json!([{"name": "numbers", "materialize": true,
        "sql": "SELECT CASE WHEN value % 10 = 0 THEN NULL ELSE value END AS n FROM generate_series(1, 20000) AS t(value)"}]);
    let query = "SELECT count(*) AS n, count(d) AS known, sum(d) AS total, \
        count(*) FILTER (WHERE d = 2 * n) AS same, double(4) AS constant \
        FROM (SELECT n, double(n) AS d FROM numbers)";
    for threads in [1, 4] {
        let result = job(root.path(), &steps, query)
            .run(limits(threads))
            .await
            .unwrap();
        assert_eq!(
            result.queries[0].data,
            json!([{"n":20000, "known":18000, "total":360_000_000, "same":18000, "constant":8}])
        );
        assert_eq!(
            used(&result),
            [("double", &[][..], &["result".to_owned()][..])]
        );
    }
}

#[tokio::test]
async fn sql_functions_build_on_each_other_and_on_the_engines_own_functions() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    // Named so that a caller sorts before the function it calls.
    write(
        &catalog,
        &expression("a_quadruple", "z_double(z_double(n))"),
    );
    write(&catalog, &expression("z_double", "n * 2"));
    write(
        &catalog,
        &json!({"name":"seven","version":"1","kind":"scalar",
        "expression":"json_get_int(document, 'x')","returns":"Int64",
        "arguments":[{"name":"document","type":"Utf8"}]}),
    );
    let mut query = table("sums", "");
    query.as_object_mut().unwrap().remove("command");
    query["query"] = json!("sums.sql");
    query["inputs"]["more"] = numbers("n");
    write(&catalog, &query);
    std::fs::write(
        catalog.join("sums/sums.sql"),
        "WITH every AS (SELECT n FROM numbers UNION ALL SELECT n FROM more)\n\
         SELECT sum(a_quadruple(n)) AS doubled FROM every WHERE n > $least -- trailing note",
    )
    .unwrap();
    // The job's own table is called `more`, and feeds the input called `numbers`.
    let steps = json!([
        {"name":"more","sql":"SELECT 10 AS n"},
        {"name":"step","function":{"name":"sums","parameters":{"least":1},
            "inputs":{"more":"SELECT 1 AS n","numbers":"SELECT n FROM more"}}}]);
    let spec = job(
        root.path(),
        &steps,
        "SELECT doubled, z_double(n) AS n, sum(z_double(1)) AS s, seven('{\"x\": 7}') AS strict, \
         seven('{\"x\": \"7\"}') AS text \
         FROM step CROSS JOIN (SELECT 5 AS n) GROUP BY doubled, z_double(n)",
    );
    let result = spec.run(limits(2)).await.unwrap();
    assert_eq!(
        result.queries[0].data,
        json!([{"doubled":40,"n":10,"s":2,"strict":7,"text":null}])
    );
    let step = ["step".to_owned()];
    let query = ["result".to_owned()];
    assert_eq!(
        used(&result),
        [
            ("a_quadruple", &step[..], &[][..]),
            ("seven", &[][..], &query[..]),
            ("sums", &step[..], &[][..]),
            ("z_double", &step[..], &query[..]),
        ]
    );
}

#[tokio::test]
async fn preparation_plans_functions_without_running_them() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    write(&catalog, &table("crash_table", "crash"));
    write(&catalog, &scalar("crash", "crash"));
    write(&catalog, &expression("half", "n / 2"));
    let prepare = async |steps: &Value, query: &str| {
        let bytes = serde_json::to_vec(&job(root.path(), steps, query)).unwrap();
        let path = root.path().join("job.json");
        std::fs::write(&path, &bytes).unwrap();
        let spec: PrepareJobSpec = serde_json::from_value(json!({"inputs": [],
            "job": {"path": path, "sha256": format!("{:x}", Sha256::digest(&bytes))}}))
        .unwrap();
        spec.prepare(limits(1)).await
    };
    let query = "SELECT crash(doubled) AS a, crash(1) AS b, half(doubled) AS c FROM step";
    prepare(&call("crash_table"), query).await.unwrap();
    let mut steps = call("crash_table");
    steps[0]["function"]["inputs"]["numbers"] = json!("SELECT 'text' AS n");
    let error = prepare(&steps, query).await.unwrap_err();
    assert_eq!(error.code(), "function_columns");
}

#[tokio::test]
async fn broken_programs_fail_the_job_with_their_reason() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    write(&catalog, &table("wrong_column", "wrong-column"));
    write(&catalog, &table("crash_table", "crash"));
    write(&catalog, &scalar("crash", "crash"));
    write(&catalog, &scalar("wrong_rows", "wrong-rows"));
    for (name, entry) in [
        ("sleep_table", table("sleep_table", "sleep")),
        ("sleep", scalar("sleep", "sleep")),
    ] {
        let mut entry = entry;
        entry["timeout_seconds"] = json!(1);
        assert_eq!(entry["name"], name);
        write(&catalog, &entry);
    }
    let mut secret = table("secret", "double-table");
    secret["environment"] = json!(["DOCSPEC_TEST_VARIABLE_NOBODY_SETS"]);
    write(&catalog, &secret);
    let none = json!([]);
    for (steps, query, code, text) in [
        (
            call("wrong_column"),
            "SELECT 1",
            "function_columns",
            "other Int64",
        ),
        (
            call("crash_table"),
            "SELECT 1",
            "function_failed",
            "crashed on purpose",
        ),
        (
            call("sleep_table"),
            "SELECT 1",
            "function_timeout",
            "after 1 seconds",
        ),
        (
            call("secret"),
            "SELECT 1",
            "missing_environment",
            "NOBODY_SETS",
        ),
        (call("absent"), "SELECT 1", "missing_function", "absent"),
        (
            call("crash"),
            "SELECT 1",
            "invalid_spec",
            "call it inside a query",
        ),
        (
            none.clone(),
            "SELECT crash(1)",
            "function_failed",
            "crashed on purpose",
        ),
        (
            none.clone(),
            "SELECT sleep(1)",
            "function_timeout",
            "after 1 seconds",
        ),
        (
            none,
            "SELECT wrong_rows(1)",
            "function_rows",
            "returned 0 rows for 1",
        ),
    ] {
        let (actual, message) = refusal(root.path(), &steps, query).await;
        assert!(
            actual == code && message.contains(text),
            "{query}: {actual}: {message}"
        );
    }
}

#[tokio::test]
async fn invalid_entries_are_refused_before_the_job_starts() {
    let mut fetching = scalar("fetching", "double");
    fetching["repeatable"] = json!(false);
    let mut missing = scalar("missing", "double");
    missing["files"] = json!(["absent.py"]);
    let mut outside = scalar("outside", "double");
    outside["files"] = json!(["../secret"]);
    let mut both = scalar("both", "double");
    both["expression"] = json!("n");
    let mut misspelled = scalar("misspelled", "double");
    misspelled["comand"] = json!([]);
    for (entry, text) in [
        (fetching, "must be repeatable"),
        (missing, "absent.py is not a file"),
        (outside, "inside the function's root folder"),
        (both, "exactly one of command"),
        (misspelled, "unknown field"),
        (scalar("Upper", "double"), "lowercase"),
        (scalar("abs", "double"), "built-in"),
        (expression("again", "again(n) + 1"), "calls itself"),
        (
            expression("total", "sum(n)"),
            "pass aggregates in as arguments",
        ),
        (
            expression("dice", "CAST(random() * n AS BIGINT)"),
            "immutable",
        ),
        (expression("typo", "m + 1"), "typo"),
    ] {
        let root = tempfile::tempdir().unwrap();
        write(&root.path().join("catalog"), &entry);
        let (_, message) = refusal(root.path(), &json!([]), "SELECT 1").await;
        assert!(message.contains(text), "{}: {message}", entry["name"]);
    }
}

#[tokio::test]
async fn a_function_can_use_and_fingerprint_code_elsewhere_in_its_project() {
    let root = tempfile::tempdir().unwrap();
    let mut entry = expression("shared", "n");
    let object = entry.as_object_mut().unwrap();
    object.remove("expression");
    object.insert("root".into(), json!("../.."));
    object.insert("command".into(), json!(["library/program", "double"]));
    object.insert("files".into(), json!(["library/program"]));
    write(&root.path().join("catalog"), &entry);
    let program = root.path().join("library/program");
    std::fs::create_dir(program.parent().unwrap()).unwrap();
    std::fs::copy(env!("CARGO_BIN_EXE_rust_function"), &program).unwrap();
    let spec = job(root.path(), &json!([]), "SELECT shared(4) AS n");
    let before = spec.run(limits(1)).await.unwrap();
    assert_eq!(before.queries[0].data, json!([{"n":8}]));
    let mut bytes = std::fs::read(&program).unwrap();
    bytes.push(0);
    std::fs::write(&program, bytes).unwrap();
    let after = spec.run(limits(1)).await.unwrap();
    assert_ne!(before.functions[0].sha256, after.functions[0].sha256);
}

#[tokio::test]
async fn a_query_function_reads_only_what_its_entry_declares() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    let mut entry = table("peek", "");
    entry.as_object_mut().unwrap().remove("command");
    entry["query"] = json!("peek.sql");
    write(&catalog, &entry);
    std::fs::write(
        catalog.join("peek/peek.sql"),
        "SELECT n AS doubled FROM numbers WHERE n IN (SELECT n FROM other)",
    )
    .unwrap();
    let mut steps = call("peek");
    steps
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"name":"other","sql":"SELECT 1 AS n"}));
    let (code, message) = refusal(root.path(), &steps, "SELECT 1").await;
    assert!(
        code == "invalid_function" && message.contains("other"),
        "{message}"
    );
}

#[tokio::test]
async fn a_pinned_job_refuses_changed_code() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    write(&catalog, &expression("twice", "n * 2"));
    let mut spec = job(root.path(), &json!([]), "SELECT twice(2) AS n");
    let sha256 = spec.run(limits(1)).await.unwrap().functions[0]
        .sha256
        .clone();
    spec.functions[0].path = catalog.join("twice");
    spec.functions[0].sha256 = Some(sha256);
    assert_eq!(
        spec.run(limits(1)).await.unwrap().queries[0].data,
        json!([{"n":4}])
    );
    write(&catalog, &expression("twice", "n * 3"));
    let failure = spec.run(limits(1)).await.unwrap_err();
    assert_eq!(failure.error.code(), "function_changed");
}

#[tokio::test]
async fn programs_see_only_a_basic_environment() {
    let root = tempfile::tempdir().unwrap();
    let mut entry = table("environment", "environment");
    entry["returns"] = json!([{"name":"count","type":"Float64"}]);
    write(&root.path().join("catalog"), &entry);
    let result = job(root.path(), &call("environment"), "SELECT count FROM step")
        .run(limits(1))
        .await
        .unwrap();
    // The program search path and the folder with DocSpec's Python helper.
    assert_eq!(result.queries[0].data, json!([{"count":2.0}]));
}

#[tokio::test]
async fn catalog_tests_pass_fail_and_name_what_differs() {
    let root = tempfile::tempdir().unwrap();
    let catalog = root.path().join("catalog");
    let mut good = table("good", "double-table");
    good["tests"] = json!([
        {"name":"doubles","inputs":{"numbers":[{"n":1},{"n":null}]},"expected":[{"doubled":2},{}]},
        {"name":"empty","inputs":{"numbers":[]},"expected":[]}]);
    let mut wrong = scalar("wrong", "double");
    wrong["tests"] = json!([{"name":"adds","arguments":[[1],[5]],"expected":[2,6]},
        {"name":"works","arguments":[[1]],"expected":[2]}]);
    let mut crash = scalar("crash", "crash");
    crash["tests"] = json!([{"name":"crashes","arguments":[[1]],"expected_error":"on purpose"}]);
    for entry in [good, wrong, crash, expression("untried", "n")] {
        write(&catalog, &entry);
    }
    let reports = test_catalog(&catalog, None, limits(2)).await.unwrap();
    let status = reports
        .iter()
        .map(|r| (r.name.as_deref().unwrap(), r.status))
        .collect::<Vec<_>>();
    assert_eq!(
        status,
        [
            ("crash", "passed"),
            ("good", "passed"),
            ("untried", "untested"),
            ("wrong", "failed")
        ]
    );
    let failed = &reports[3].tests[0];
    assert!(!failed.passed && reports[3].tests[1].passed);
    assert_eq!(
        failed.message.as_deref(),
        Some("row 1: expected {\"result\":6}, but got {\"result\":10}")
    );
    let one = test_catalog(&catalog, Some("good"), limits(2))
        .await
        .unwrap();
    assert_eq!(one.len(), 1);
    assert!(
        test_catalog(&catalog, Some("absent"), limits(2))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn jobs_without_functions_keep_their_format() {
    let root = tempfile::tempdir().unwrap();
    let mut spec = job(root.path(), &json!([]), "SELECT 1 AS n");
    spec.functions.clear();
    assert!(
        serde_json::to_value(&spec)
            .unwrap()
            .get("functions")
            .is_none()
    );
    let result = spec.run(limits(1)).await.unwrap();
    assert!(
        serde_json::to_value(&result)
            .unwrap()
            .get("functions")
            .is_none()
    );
}

/// Run with `python3` on the path that has pandas and pyarrow.
#[tokio::test]
#[ignore = "needs python3 with pandas and pyarrow"]
async fn the_example_catalog_passes_its_own_tests() {
    let catalog = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/functions");
    let reports = test_catalog(&catalog, None, limits(1)).await.unwrap();
    assert!(
        reports.iter().all(|report| report.status == "passed"),
        "{reports:?}"
    );
}
