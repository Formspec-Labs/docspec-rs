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
        (iii) Standard utility allowances (SUA) for households.\n\
        (iv) Homeless shelter deduction.";
    let sub_iii = "(iii) Standard utility allowances (SUA) for households.";
    let sub_iv = "(iv) Homeless shelter deduction.";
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

    // Arrow byte budget refuses oversized column cleanly without panicking.
    assert_eq!(
        anchors_to_record_batch_with_string_limit(&from_batch, 32)
            .unwrap_err()
            .code(),
        "invalid_leaf_anchor"
    );

    let bodies = BTreeMap::from([("cfr:7:273.9".to_string(), body.to_string())]);
    verify_leaf_anchor_collection(&from_batch, &bodies).unwrap();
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
        Some(
            "(iii) Standard utility allowances (SUA) for households.\n(iv) Homeless shelter deduction."
        )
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
    forged.anchor_text = "(iii) Forged text with exact same character count......".to_string();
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
    // Positive cross-lane producer fixture matching spicy-docs `LeafAnchor.to_mapping()` exactly,
    // including both ASCII legal outline paths and Unicode label tokens.
    let unicode_body = "§ 10 — Special Clause\n(α) First clause.\n(β) Second clause.";
    let clause_a = "(α) First clause.";
    let a_start = unicode_body[..unicode_body.find(clause_a).unwrap()]
        .chars()
        .count();
    let a_end = a_start + clause_a.chars().count();
    let unicode_sha = parent_body_sha256(unicode_body);

    let producer_line = serde_json::json!({
        "schema_version": "leaf-anchor/1",
        "anchor_path": "manual:section-10/(α)",
        "parent_id": "manual:section-10",
        "sub_path": "(α)",
        "char_start": a_start,
        "char_end": a_end,
        "anchor_text": clause_a,
        "confidence": "label_inferred",
        "extractor_version": "spicy-docs-leaf-anchor/1",
        "parent_body_sha256": unicode_sha
    })
    .to_string();
    let parsed = parse_anchors_jsonl(&producer_line).unwrap();
    assert_eq!(parsed.len(), 1);
    verify_leaf_anchor(&parsed[0], unicode_body).unwrap();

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
    ];
    for bad in negative_records {
        assert!(
            LeafAnchor::from_json_str(&bad).is_err(),
            "wire record must be rejected: {bad}"
        );
    }
}
