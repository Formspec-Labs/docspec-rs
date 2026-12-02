//! Integration tests for derived `leaf-anchor/1` storage, verification, and staleness guards.
// Rust guideline compliant 2026-02-21

use std::collections::BTreeMap;

use docspec::leaf_anchors::{
    LEAF_ANCHOR_SCHEMA_VERSION, LeafAnchor, LeafAnchorConfidence, LeafAnchorResolver,
    ResolutionStatus, anchors_to_record_batch, parent_body_sha256, parse_anchors_jsonl,
    record_batch_to_anchors, serialize_anchors_jsonl, verify_leaf_anchor,
    verify_leaf_anchor_collection,
};

#[test]
fn leaf_anchor_contract_round_trips_jsonl_arrow_and_enforces_staleness_and_collisions() {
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

    // Canonical wire contract check matching leaf-anchor-contract.md.
    let wire: serde_json::Value = serde_json::to_value(&anchor_iii).unwrap();
    assert_eq!(wire["schema_version"], LEAF_ANCHOR_SCHEMA_VERSION);
    assert_eq!(wire["anchor_path"], "cfr:7:273.9/(d)(6)(iii)");
    assert_eq!(wire["parent_id"], "cfr:7:273.9");
    assert_eq!(wire["sub_path"], "(d)(6)(iii)");
    assert_eq!(wire["confidence"], "label_inferred");
    assert_eq!(wire["parent_body_sha256"], parent_body_sha256(body));

    // JSONL -> Arrow RecordBatch -> verified resolver round-trip.
    let jsonl = serialize_anchors_jsonl(&[anchor_iv.clone(), anchor_iii.clone()]).unwrap();
    let from_jsonl = parse_anchors_jsonl(&jsonl).unwrap();
    let batch = anchors_to_record_batch(&from_jsonl).unwrap();
    let from_batch = record_batch_to_anchors(&batch).unwrap();
    assert_eq!(from_batch.len(), 2);

    let bodies = BTreeMap::from([("cfr:7:273.9".to_string(), body.to_string())]);
    verify_leaf_anchor_collection(&from_batch, &bodies).unwrap();
    let resolver = LeafAnchorResolver::from_verified(from_batch, &bodies).unwrap();

    // Descendant fallback across fresh siblings covers (iii) through (iv).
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

    // Tampered anchor text with identical length & terminal label against matching SHA-256 fails closed.
    let mut forged = anchor_iii;
    forged.anchor_text = "(iii) Forged text with exact same character count......".to_string();
    assert_eq!(forged.anchor_text.chars().count(), sub_iii.chars().count());
    forged.validate_structure().unwrap();
    assert_eq!(
        verify_leaf_anchor(&forged, body).unwrap_err().code(),
        "invalid_leaf_anchor"
    );
}
