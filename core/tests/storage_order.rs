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

#[test]
fn mixed_version_formats_choose_the_same_winner_in_any_row_order() {
    // Storage adapters need not return their candidates in a particular order.
    for versions in [
        ["1.5", "1.9.0", "v2.0.0"],
        ["1.0.0-01", "1.0.0-beta", "1.0.0"],
        ["2026-02-14", "2026-09-01", "2026-10-01"],
        ["2026.9.0", "2026.10-rc", "2026.10.0"],
    ] {
        let rows = versions.map(|v| candidate(v, "1.0.0"));
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let best = order
                .into_iter()
                .map(|i| &rows[i])
                .max_by(|a, b| a.compare_version(b))
                .unwrap();
            assert_eq!(
                best.version.as_deref(),
                Some(versions[2]),
                "{versions:?} in {order:?}"
            );
        }
    }
}

#[test]
fn mixed_order_is_transitive_for_business_and_package_versions() {
    let labels = [
        "",
        "snapshot",
        "0.1",
        "1.0",
        "1.0.0-01",
        "1.0.0-beta",
        "1.0.0",
        "v1.0.0",
        "1.0.0+build",
        "1.0.0.1",
        "1.10",
        "2.0.0-rc.1",
        "v2.0.0",
        "2026-10-11",
    ];
    for rows in [
        labels.map(|v| candidate(v, "1.0.0")),
        labels.map(|v| candidate("1.0.0", v)),
    ] {
        for a in &rows {
            for b in &rows {
                for c in &rows {
                    if a.compare_version(b).is_ge() && b.compare_version(c).is_ge() {
                        assert!(a.compare_version(c).is_ge(), "{a:?} >= {b:?} >= {c:?}");
                    }
                }
            }
        }
    }
}
