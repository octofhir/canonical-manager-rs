//! Storage adapters can use the resolver's comparison without enabling SQLite.
use octofhir_canonical_core::domain::ResourceIndex;
use serde_json::json;

fn candidate(version: &str, package: &str) -> ResourceIndex {
    serde_json::from_value(json!({
        "canonical_url":"https://example.org/ValueSet/colors",
        "resource_type":"ValueSet",
        "package_name":"org.example.colors",
        "package_version":package,
        "fhir_version":"4.0.1",
        "file_path":"colors.json",
        "version":version
    }))
    .unwrap()
}

#[test]
fn storage_prefers_business_version_before_package_version() {
    let latest = candidate("v1.10.0", "1.0.0");
    for older in [
        candidate("1.9.0", "3.0.0"),
        candidate("1.10.0-beta.1", "3.0.0"),
        candidate("1.10.0", "0.9.0"),
    ] {
        assert!(latest.compare_version(&older).is_gt());
        assert!(older.compare_version(&latest).is_lt());
    }
    assert!(latest.compare_version(&latest).is_eq());
}

#[test]
fn numeric_segments_work_without_semver() {
    let left = candidate("2026.10", "1");
    let right = candidate("2026.9", "2");
    assert!(left.compare_version(&right).is_gt());
}
