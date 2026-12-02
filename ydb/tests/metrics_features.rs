//! Regression checks for the public Cargo feature contract.

use std::process::Command;

use serde_json::Value;

#[test]
fn metrics_feature_manifest_contract() {
    let output = Command::new(env!("CARGO"))
        .args(["metadata", "--format-version", "1", "--no-deps", "--locked"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("cargo metadata must start");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let metadata: Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata must return valid JSON");
    let package = metadata["packages"]
        .as_array()
        .expect("metadata packages must be an array")
        .iter()
        .find(|package| package["name"] == "ydb")
        .expect("metadata must contain the ydb package");

    let default_features = package["features"]["default"]
        .as_array()
        .expect("ydb default features must be an array");
    assert!(
        default_features
            .iter()
            .any(|feature| feature.as_str() == Some("metrics")),
        "the metrics feature must remain enabled by default"
    );

    let metrics_features = package["features"]["metrics"]
        .as_array()
        .expect("the metrics feature must be an array");
    assert!(
        metrics_features
            .iter()
            .any(|feature| feature.as_str() == Some("dep:metrics")),
        "the metrics feature must enable only the optional dependency"
    );

    let metrics_dependency = package["dependencies"]
        .as_array()
        .expect("ydb dependencies must be an array")
        .iter()
        .find(|dependency| dependency["name"] == "metrics")
        .expect("ydb must declare its metrics dependency");
    assert_eq!(
        metrics_dependency["optional"].as_bool(),
        Some(true),
        "the metrics dependency must remain optional"
    );
}
