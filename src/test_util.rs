use crate::schema::BiolinkSchema;
use std::path::PathBuf;

const BIOLINK_MODEL_URL: &str = "https://w3id.org/biolink/biolink-model.yaml";

/// Return the path to biolink-model.yaml, downloading it if necessary.
///
/// Checks `CARGO_MANIFEST_DIR/tests/biolink-model.yaml` first; if missing,
/// downloads from the w3id PURL and caches it there.
pub fn ensure_biolink_model() -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("biolink-model.yaml");

    if path.exists() {
        return path;
    }

    eprintln!("Downloading biolink-model.yaml from {BIOLINK_MODEL_URL} ...");
    let body = ureq::get(BIOLINK_MODEL_URL)
        .call()
        .expect("Failed to download biolink-model.yaml")
        .into_body()
        .read_to_string()
        .expect("Failed to read response body");

    std::fs::write(&path, body).expect("Failed to write biolink-model.yaml");
    eprintln!("Saved to {}", path.display());
    path
}

/// Load a BiolinkSchema from the (possibly downloaded) biolink-model.yaml.
pub fn get_test_schema() -> BiolinkSchema {
    let path = ensure_biolink_model();
    BiolinkSchema::from_yaml(&path).expect("Failed to load biolink-model.yaml")
}
