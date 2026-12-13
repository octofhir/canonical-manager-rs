#![cfg(feature = "cli")]

use octofhir_canonical_manager::{CanonicalManager, FcmConfig};
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command};

fn command(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_octofhir-fcm"));
    cmd.current_dir(root)
        .args(["--config", "fcm.toml", "resolve-id"]);
    cmd
}

#[test]
fn resolve_id_requires_one_scope_and_a_logical_reference() {
    let root = tempfile::tempdir().unwrap();
    for args in [
        vec!["Patient/example"],
        vec![
            "Patient/example",
            "--package",
            "test@1",
            "--fhir-version",
            "4.0.1",
        ],
        vec!["Patient/example", "--package", "test"],
        vec!["Patient/example", "--package", "test@"],
        vec!["Patient/", "--package", "test@1"],
        vec!["Patient/example/_history/2", "--package", "test@1"],
        vec![
            "https://example.org/Patient/example",
            "--fhir-version",
            "4.0.1",
        ],
    ] {
        let output = command(root.path()).args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
    }
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[tokio::test]
async fn resolve_id_outputs_one_json_result_and_fails_on_ambiguity() {
    let root = tempfile::tempdir().unwrap();
    let config = FcmConfig::test_config(root.path());
    fs::write(
        root.path().join("fcm.toml"),
        toml::to_string(&config).unwrap(),
    )
    .unwrap();
    let manager = CanonicalManager::new(config).await.unwrap();
    for namespace in ["one", "two"] {
        let resources = root.path().join(namespace);
        fs::create_dir(&resources).unwrap();
        fs::write(
            resources.join("patient.json"),
            json!({
                "resourceType":"Patient","id":"example","active":namespace=="one"
            })
            .to_string(),
        )
        .unwrap();
        manager
            .load_resources_from_directory(&resources, namespace)
            .await
            .unwrap();
    }
    drop(manager);
    let run = |args: &[&str]| {
        command(root.path())
            .args(["Patient/example", "--format", "json"])
            .args(args)
            .output()
            .unwrap()
    };

    let found = run(&["--package", "local.one@dev"]);
    assert!(
        found.status.success(),
        "{}",
        String::from_utf8_lossy(&found.stderr)
    );
    let body: Value = serde_json::from_slice(&found.stdout).unwrap();
    assert_eq!(body["package_info"]["name"], "local.one");
    assert_eq!(body["resolution_path"], "ResourceId");
    assert_eq!(body["resource"]["content"]["active"], true);

    let ambiguous = run(&["--fhir-version", "4.0.1"]);
    assert!(!ambiguous.status.success());
    assert!(ambiguous.stdout.is_empty());
    let error = String::from_utf8_lossy(&ambiguous.stderr);
    assert!(error.contains("2 matches"), "{error}");
    assert!(error.contains("--package"), "{error}");
}
