//! Integration tests for derived `leaf-anchor/1` storage, verification, and staleness guards.
// Rust guideline compliant 2026-02-21

use std::collections::BTreeMap;

use docspec::leaf_anchors::{
    LEAF_ANCHOR_SCHEMA_VERSION, LeafAnchor, LeafAnchorConfidence, LeafAnchorResolver,
    ResolutionStatus, anchors_to_record_batch, anchors_to_record_batch_with_string_limit,
    parent_body_sha256, parse_anchors_jsonl, record_batch_to_anchors, serialize_anchors_jsonl,
    verify_leaf_anchor, verify_leaf_anchor_collection,
};

#[test]
fn leaf_anchor_contract_round_trips_jsonl_arrow_and_enforces_staleness_and_forged_digest_refusal() {
    let body = "§ 273.9(d) Income deductions — SNAP.\n\
        (6) Excess shelter deduction.\n\
        (iii) Standard utility allowances (SUA) — § 273.9(d)(6)(iii) for qualifying SNAP households.\n\
        (iv) Homeless shelter deduction — § 273.9(d)(6)(iv) for qualifying SNAP households.";
    let sub_iii = "(iii) Standard utility allowances (SUA) — § 273.9(d)(6)(iii) for qualifying SNAP households.";
    let sub_iv =
        "(iv) Homeless shelter deduction — § 273.9(d)(6)(iv) for qualifying SNAP households.";
    let iii_start = body[..body.find(sub_iii).unwrap()].chars().count();
    let iii_end = iii_start + sub_iii.chars().count();
    let iv_start = body[..body.find(sub_iv).unwrap()].chars().count();
    let iv_end = iv_start + sub_iv.chars().count();

    let anchor_iii = LeafAnchor::build(
        "cfr:7:273.9",
        "(d)(6)(iii)",
        body,
        iii_start,
        iii_end,
        LeafAnchorConfidence::LabelInferred,
        "spicy-docs-leaf-anchor/1",
    )
    .unwrap();
    let anchor_iv = LeafAnchor::build(
        "cfr:7:273.9",
        "(d)(6)(iv)",
        body,
        iv_start,
        iv_end,
        LeafAnchorConfidence::LabelInferred,
        "spicy-docs-leaf-anchor/1",
    )
    .unwrap();

    // Canonical wire contract check matching leaf-anchor-contract.md and spicy-docs producer JSON.
    let expected_sha = parent_body_sha256(body);
    let wire: serde_json::Value = serde_json::to_value(&anchor_iii).unwrap();
    assert_eq!(wire["schema_version"], LEAF_ANCHOR_SCHEMA_VERSION);
    assert_eq!(wire["anchor_path"], "cfr:7:273.9/(d)(6)(iii)");
    assert_eq!(wire["parent_id"], "cfr:7:273.9");
    assert_eq!(wire["sub_path"], "(d)(6)(iii)");
    assert_eq!(wire["confidence"], "label_inferred");
    assert_eq!(wire["parent_body_sha256"], expected_sha);

    // JSONL -> Arrow RecordBatch -> verified resolver round-trip.
    let jsonl = serialize_anchors_jsonl(&[anchor_iv.clone(), anchor_iii.clone()]).unwrap();
    let from_jsonl = parse_anchors_jsonl(&jsonl).unwrap();
    let batch = anchors_to_record_batch(&from_jsonl).unwrap();
    let from_batch = record_batch_to_anchors(&batch).unwrap();
    assert_eq!(from_batch.len(), 2);

    // Multi-row multibyte `anchor_text` cumulative UTF-8 byte ceiling isolates `anchor_text`:
    // every single row and every other column (including 128 bytes of SHA-256) fits below the cap.
    let cumulative_text_bytes: usize = from_batch.iter().map(|a| a.anchor_text.len()).sum();
    assert!(cumulative_text_bytes > 128);
    assert!(
        from_batch
            .iter()
            .all(|a| a.anchor_text.len() < cumulative_text_bytes - 1)
    );
    anchors_to_record_batch_with_string_limit(&from_batch, cumulative_text_bytes).unwrap();
    let cap_err = anchors_to_record_batch_with_string_limit(&from_batch, cumulative_text_bytes - 1)
        .unwrap_err();
    assert_eq!(cap_err.code(), "invalid_leaf_anchor");
    assert!(cap_err.message().contains("`anchor_text`"));

    // Construct the verified resolver directly (single verification pass without redundant copy).
    let bodies = BTreeMap::from([("cfr:7:273.9".to_string(), body.to_string())]);
    let resolver = LeafAnchorResolver::from_verified(from_batch, &bodies).unwrap();

    // Descendant fallback across fresh siblings covers (iii) through (iv) in both modes.
    let desc = resolver
        .resolve_against_body("cfr:7:273.9", "(d)(6)", body)
        .unwrap();
    assert_eq!(desc.status, ResolutionStatus::DescendantFallback);
    assert_eq!(desc.char_start, Some(iii_start));
    assert_eq!(desc.char_end, Some(iv_end));
    assert_eq!(
        desc.anchor_text.as_deref(),
        Some(&format!("{sub_iii}\n{sub_iv}")[..])
    );
    assert_eq!(
        resolver
            .resolve_with_sha256("cfr:7:273.9", "(d)(6)", &expected_sha)
            .unwrap(),
        desc
    );

    // Mixed fresh/stale descendants fail closed as Stale (never returning partial span).
    let mut mixed_stale_iv = anchor_iv;
    mixed_stale_iv.parent_body_sha256 = "0".repeat(64);
    let mixed_resolver =
        LeafAnchorResolver::from_anchors(vec![anchor_iii.clone(), mixed_stale_iv]).unwrap();
    let mixed_res = mixed_resolver
        .resolve_against_body("cfr:7:273.9", "(d)(6)", body)
        .unwrap();
    assert_eq!(mixed_res.status, ResolutionStatus::Stale);
    assert!(mixed_res.char_start.is_none());
    assert!(mixed_res.anchor_text.is_none());
    assert_eq!(mixed_res.stale_anchor_paths, vec!["cfr:7:273.9/(d)(6)(iv)"]);

    // Tampered anchor text with identical length, terminal label, AND matching parent_body_sha256:
    // MUST fail closed at body verification, verified resolver construction, AND digest-only API!
    let mut forged = anchor_iii;
    forged.anchor_text = format!(
        "(iii) {}",
        "x".repeat(sub_iii.chars().count() - "(iii) ".chars().count())
    );
    assert_eq!(forged.anchor_text.chars().count(), sub_iii.chars().count());
    forged.validate_structure().unwrap();
    assert_eq!(
        verify_leaf_anchor(&forged, body).unwrap_err().code(),
        "invalid_leaf_anchor"
    );
    assert_eq!(
        LeafAnchorResolver::from_verified(vec![forged.clone()], &bodies)
            .unwrap_err()
            .code(),
        "invalid_leaf_anchor"
    );
    let unverified_forged = LeafAnchorResolver::from_anchors(vec![forged]).unwrap();
    assert_eq!(
        unverified_forged
            .resolve_with_sha256("cfr:7:273.9", "(d)(6)(iii)", &expected_sha)
            .unwrap_err()
            .code(),
        "invalid_leaf_anchor"
    );
    assert_eq!(
        unverified_forged
            .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)", body)
            .unwrap_err()
            .code(),
        "invalid_leaf_anchor"
    );
}

#[test]
fn leaf_anchor_cross_lane_producer_wire_fixtures_match_spicy_docs_grammar() {
    // Verbatim JSONL fixtures emitted directly by Python
    // `spicy-docs/src/spicy_docs/extraction/leaf_anchors.py`
    // (`extract_leaf_anchors` + `write_leaf_anchors_jsonl`), covering:
    // 1. Multi-level CFR hierarchy with multibyte UTF-8 (`§`, `—`), and
    // 2. Boundary cases accepted by Python: interior spaces in `parent_id`,
    //    surrounding whitespace in `extractor_version`, and Unicode label `(α)`.
    let cfr_body = "§ 273.9(d) Income deductions — SNAP.\n\
(d) Income deductions.\n\
(6) Excess shelter deduction.\n\
(i) Rent.\n\
(ii) Mortgage.\n\
(iii) Standard utility allowances (SUA).";
    let edge_body = "(α) Greek clause with space parent.";

    let python_emitted_jsonl = concat!(
        r#"{"anchor_path": "cfr:7:273.9/(d)", "anchor_text": "(d) Income deductions.\n(6) Excess shelter deduction.\n(i) Rent.\n(ii) Mortgage.\n(iii) Standard utility allowances (SUA).", "char_end": 155, "char_start": 37, "confidence": "label_inferred", "extractor_version": "spicy-docs-leaf-anchor/1", "parent_body_sha256": "55e170a01f7b678ff60736b24907db3c52e247734d1b821feb3ac4bac4f194c2", "parent_id": "cfr:7:273.9", "schema_version": "leaf-anchor/1", "sub_path": "(d)"}"#,
        "\n",
        r#"{"anchor_path": "cfr:7:273.9/(d)(6)", "anchor_text": "(6) Excess shelter deduction.\n(i) Rent.\n(ii) Mortgage.\n(iii) Standard utility allowances (SUA).", "char_end": 155, "char_start": 60, "confidence": "label_inferred", "extractor_version": "spicy-docs-leaf-anchor/1", "parent_body_sha256": "55e170a01f7b678ff60736b24907db3c52e247734d1b821feb3ac4bac4f194c2", "parent_id": "cfr:7:273.9", "schema_version": "leaf-anchor/1", "sub_path": "(d)(6)"}"#,
        "\n",
        r#"{"anchor_path": "cfr:7:273.9/(d)(6)(i)", "anchor_text": "(i) Rent.", "char_end": 99, "char_start": 90, "confidence": "label_inferred", "extractor_version": "spicy-docs-leaf-anchor/1", "parent_body_sha256": "55e170a01f7b678ff60736b24907db3c52e247734d1b821feb3ac4bac4f194c2", "parent_id": "cfr:7:273.9", "schema_version": "leaf-anchor/1", "sub_path": "(d)(6)(i)"}"#,
        "\n",
        r#"{"anchor_path": "cfr:7:273.9/(d)(6)(ii)", "anchor_text": "(ii) Mortgage.", "char_end": 114, "char_start": 100, "confidence": "label_inferred", "extractor_version": "spicy-docs-leaf-anchor/1", "parent_body_sha256": "55e170a01f7b678ff60736b24907db3c52e247734d1b821feb3ac4bac4f194c2", "parent_id": "cfr:7:273.9", "schema_version": "leaf-anchor/1", "sub_path": "(d)(6)(ii)"}"#,
        "\n",
        r#"{"anchor_path": "cfr:7:273.9/(d)(6)(iii)", "anchor_text": "(iii) Standard utility allowances (SUA).", "char_end": 155, "char_start": 115, "confidence": "label_inferred", "extractor_version": "spicy-docs-leaf-anchor/1", "parent_body_sha256": "55e170a01f7b678ff60736b24907db3c52e247734d1b821feb3ac4bac4f194c2", "parent_id": "cfr:7:273.9", "schema_version": "leaf-anchor/1", "sub_path": "(d)(6)(iii)"}"#,
        "\n",
        r#"{"anchor_path": "manual 10/(α)", "anchor_text": "(α) Greek clause with space parent.", "char_end": 35, "char_start": 0, "confidence": "label_inferred", "extractor_version": " spicy-docs-leaf-anchor/1 ", "parent_body_sha256": "f9c75e2760c64cb72c87f1758f560655f4d5882d4d0e747761783c58b0cee50f", "parent_id": "manual 10", "schema_version": "leaf-anchor/1", "sub_path": "(α)"}"#,
        "\n",
    );

    let parsed = parse_anchors_jsonl(python_emitted_jsonl).unwrap();
    assert_eq!(parsed.len(), 6);
    let bodies = BTreeMap::from([
        ("cfr:7:273.9".to_string(), cfr_body.to_string()),
        ("manual 10".to_string(), edge_body.to_string()),
    ]);
    // Standalone borrowed verification path.
    verify_leaf_anchor_collection(&parsed, &bodies).unwrap();

    // Verified resolver over the exact Python-emitted records.
    let resolver = LeafAnchorResolver::from_verified(parsed, &bodies).unwrap();
    let exact = resolver
        .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)", cfr_body)
        .unwrap();
    assert_eq!(exact.status, ResolutionStatus::Exact);
    assert_eq!(
        exact.anchor_text.as_deref(),
        Some("(iii) Standard utility allowances (SUA).")
    );
    let edge_exact = resolver
        .resolve_against_body("manual 10", "(α)", edge_body)
        .unwrap();
    assert_eq!(edge_exact.status, ResolutionStatus::Exact);
    assert_eq!(edge_exact.anchor_text.as_deref(), Some(edge_body));
    let ancestor = resolver
        .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)(A)", cfr_body)
        .unwrap();
    assert_eq!(ancestor.status, ResolutionStatus::AncestorFallback);
    assert_eq!(
        ancestor.matched_anchor_path.as_deref(),
        Some("cfr:7:273.9/(d)(6)(iii)")
    );
    let stale = resolver
        .resolve_against_body("cfr:7:273.9", "(d)(6)(iii)", &format!("{cfr_body} "))
        .unwrap();
    assert_eq!(stale.status, ResolutionStatus::Stale);
    assert!(stale.anchor_text.is_none());

    // Negative cross-lane wire fixtures that both Python and Rust MUST reject.
    let negative_records = [
        // 1. Slash-separated sub_path (not canonical chained parenthesized tokens).
        serde_json::json!({
            "schema_version": "leaf-anchor/1",
            "anchor_path": "cfr:7:273.9/d/6/iii",
            "parent_id": "cfr:7:273.9",
            "sub_path": "d/6/iii",
            "char_start": 0,
            "char_end": 10,
            "anchor_text": "(iii) text",
            "confidence": "label_inferred",
            "extractor_version": "spicy-docs-leaf-anchor/1",
            "parent_body_sha256": "a".repeat(64)
        })
        .to_string(),
        // 2. Empty anchor_path on wire.
        serde_json::json!({
            "schema_version": "leaf-anchor/1",
            "anchor_path": "",
            "parent_id": "cfr:7:273.9",
            "sub_path": "(iii)",
            "char_start": 0,
            "char_end": 10,
            "anchor_text": "(iii) text",
            "confidence": "label_inferred",
            "extractor_version": "spicy-docs-leaf-anchor/1",
            "parent_body_sha256": "a".repeat(64)
        })
        .to_string(),
        // 3. Bare unparenthesized label at head.
        serde_json::json!({
            "schema_version": "leaf-anchor/1",
            "anchor_path": "cfr:7:273.9/(iii)",
            "parent_id": "cfr:7:273.9",
            "sub_path": "(iii)",
            "char_start": 0,
            "char_end": 10,
            "anchor_text": "iii. text!",
            "confidence": "label_inferred",
            "extractor_version": "spicy-docs-leaf-anchor/1",
            "parent_body_sha256": "a".repeat(64)
        })
        .to_string(),
        // 4. Trailing slash in parent_id.
        serde_json::json!({
            "schema_version": "leaf-anchor/1",
            "anchor_path": "cfr:7:273.9//(iii)",
            "parent_id": "cfr:7:273.9/",
            "sub_path": "(iii)",
            "char_start": 0,
            "char_end": 10,
            "anchor_text": "(iii) text",
            "confidence": "label_inferred",
            "extractor_version": "spicy-docs-leaf-anchor/1",
            "parent_body_sha256": "a".repeat(64)
        })
        .to_string(),
        // 5. Positional JSON array tuple instead of JSON object mapping.
        serde_json::json!([
            "leaf-anchor/1",
            "cfr:7:273.9/(iii)",
            "cfr:7:273.9",
            "(iii)",
            0,
            10,
            "(iii) text",
            "label_inferred",
            "spicy-docs-leaf-anchor/1",
            "a".repeat(64)
        ])
        .to_string(),
        // 6. Whitespace-only extractor_version.
        serde_json::json!({
            "schema_version": "leaf-anchor/1",
            "anchor_path": "cfr:7:273.9/(iii)",
            "parent_id": "cfr:7:273.9",
            "sub_path": "(iii)",
            "char_start": 0,
            "char_end": 10,
            "anchor_text": "(iii) text",
            "confidence": "label_inferred",
            "extractor_version": " \t ",
            "parent_body_sha256": "a".repeat(64)
        })
        .to_string(),
    ];
    for bad in negative_records {
        assert!(
            LeafAnchor::from_json_str(&bad).is_err(),
            "wire record must be rejected: {bad}"
        );
    }
}
