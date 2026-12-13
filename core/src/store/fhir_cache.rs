//! `~/.fhir/packages/` compatibility shim.
//!
//! Publish a package in the shared FHIR cache and retain the legacy layout:
//!
//! ```text
//! ~/.fhir/packages/<name>#<version>/package/...
//! ~/.fhir/packages/<name>-<version>/package/...
//! ```
//!
//! The bytes are linked from the file-level CAS via the existing
//! [`crate::store::Linker`] ladder so the shim doesn't duplicate disk
//! usage when the destination filesystem supports reflink/hardlink.
//!
//! Tests pass an explicit `target_root` rather than calling
//! `dirs::home_dir()` so they can route the shim into a temp dir.
//! Production callers default to `dirs::home_dir().join(".fhir/packages")`
//! via [`default_fhir_cache_root`].

use std::path::{Path, PathBuf};

use crate::error::{FcmError, Result, StorageError};
use crate::store::linker::Linker;
use crate::store::materialize::{MaterialiseReport, materialise_dir};

/// Default `~/.fhir/packages/` root. Returns `None` when `HOME` is
/// unset (CI sandboxes) so callers can decide whether to fall back to
/// a config-controlled path or skip the shim entirely.
pub fn default_fhir_cache_root() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".fhir").join("packages"))
}

/// Mirror an installed package into the shared `<name>#<version>` cache
/// and the legacy `<name>-<version>` directory. Existing shared entries
/// belong to their original installer and are never merged or refreshed.
/// The report counts files materialised across both directories.
///
/// `source_package_root` is the directory containing the extracted
/// `package/` subdir, matching the convention used by the install
/// pipeline. When the source already has the inner `package/` layer it
/// is preserved; otherwise the source's contents are placed under
/// `package/` so readers can find the manifest at `package/package.json`.
pub async fn populate_fhir_cache(
    target_root: &Path,
    name: &str,
    version: &str,
    source_package_root: &Path,
    linker: &Linker,
) -> Result<MaterialiseReport> {
    if [name, version].iter().any(|part| {
        part.is_empty() || part.contains(['/', '\\', '#']) || matches!(*part, "." | "..")
    }) {
        return Err(FcmError::Storage(StorageError::IoError {
            message: "Invalid FHIR cache package name or version".into(),
        }));
    }

    let inner_source = source_package_root.join("package");
    let actual_source = if tokio::fs::try_exists(&inner_source).await.unwrap_or(false) {
        inner_source
    } else if tokio::fs::try_exists(source_package_root)
        .await
        .unwrap_or(false)
    {
        source_package_root.to_path_buf()
    } else {
        return Err(FcmError::Storage(StorageError::IoError {
            message: format!(
                "Cannot mirror {name}@{version} to FHIR cache: source missing at {}",
                source_package_root.display()
            ),
        }));
    };

    let legacy = target_root
        .join(format!("{name}-{version}"))
        .join("package");
    let mut report = materialise_dir(&actual_source, &legacy, linker).await?;
    let shared = target_root.join(format!("{name}#{version}"));
    // Even a dangling symlink is an existing entry. Never follow a shared
    // cache path into another tool's working directory.
    match tokio::fs::symlink_metadata(&shared).await {
        Ok(_) => return Ok(report),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    // Cache readers test for the directory itself. Publish only after the
    // whole payload is available, including when two installs race.
    let staging = target_root.join(format!(".fcm-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir(&staging).await?;
    let staged = materialise_dir(&actual_source, &staging.join("package"), linker).await;
    match staged {
        Ok(files) => match tokio::fs::rename(&staging, &shared).await {
            Ok(()) => report.merge(&files),
            Err(e) => {
                let _ = tokio::fs::remove_dir_all(&staging).await;
                if tokio::fs::symlink_metadata(&shared).await.is_err() {
                    return Err(e.into());
                }
            }
        },
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(e);
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::linker::{LinkCapability, LinkerMode};
    use tempfile::TempDir;

    async fn write(p: &Path, body: &[u8]) {
        if let Some(parent) = p.parent() {
            tokio::fs::create_dir_all(parent).await.unwrap();
        }
        tokio::fs::write(p, body).await.unwrap();
    }

    #[tokio::test]
    async fn populate_writes_package_subdir_layout() {
        let tmp = TempDir::new().unwrap();
        // FHIR-standard layout: source has top-level `package/`.
        let pkg_root = tmp.path().join("hl7.fhir.r4.core-4.0.1");
        write(&pkg_root.join("package/.index.json"), b"{}").await;
        write(
            &pkg_root.join("package/StructureDefinition-Patient.json"),
            b"{}",
        )
        .await;

        let target_root = tmp.path().join("fhir");
        let linker = Linker::with_caps(LinkerMode::Copy, LinkCapability::COPY_ONLY);
        let report = populate_fhir_cache(
            &target_root,
            "hl7.fhir.r4.core",
            "4.0.1",
            &pkg_root,
            &linker,
        )
        .await
        .unwrap();
        assert_eq!(report.copied, 4);

        for key in ["hl7.fhir.r4.core#4.0.1", "hl7.fhir.r4.core-4.0.1"] {
            let mirrored = target_root.join(key).join("package");
            assert!(mirrored.join(".index.json").exists());
            assert!(mirrored.join("StructureDefinition-Patient.json").exists());
        }
    }

    #[tokio::test]
    async fn populate_handles_flat_source_layout() {
        let tmp = TempDir::new().unwrap();
        // Source without the `package/` subdir: callers that already
        // unpacked the inner directory should still produce the
        // canonical `<target>/<name>-<version>/package/...` shape.
        let pkg_root = tmp.path().join("flat-pkg");
        write(&pkg_root.join("package.json"), b"{}").await;
        write(&pkg_root.join("CodeSystem-foo.json"), b"{}").await;

        let target_root = tmp.path().join("fhir");
        let linker = Linker::with_caps(LinkerMode::Copy, LinkCapability::COPY_ONLY);
        let report = populate_fhir_cache(&target_root, "flat", "0.0.1", &pkg_root, &linker)
            .await
            .unwrap();
        assert_eq!(report.copied, 4);
        assert!(target_root.join("flat-0.0.1/package/package.json").exists());
        assert!(target_root.join("flat#0.0.1/package/package.json").exists());
    }

    #[tokio::test]
    async fn existing_shared_package_is_never_overlaid() {
        let tmp = TempDir::new().unwrap();
        let source = tmp.path().join("source");
        let target = tmp.path().join("cache");
        let shared = target.join("example#1.0.0-ballot5/package");
        write(&shared.join("package.json"), b"original").await;
        write(&source.join("package.json"), b"new").await;
        write(&source.join("extra.json"), b"{}").await;
        let linker = Linker::with_caps(LinkerMode::Copy, LinkCapability::COPY_ONLY);
        populate_fhir_cache(&target, "example", "1.0.0-ballot5", &source, &linker)
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::read(shared.join("package.json")).await.unwrap(),
            b"original"
        );
        assert!(!shared.join("extra.json").exists());
        assert!(
            target
                .join("example-1.0.0-ballot5/package/extra.json")
                .exists()
        );
    }

    #[tokio::test]
    async fn populate_errors_when_source_missing() {
        let tmp = TempDir::new().unwrap();
        let target_root = tmp.path().join("fhir");
        let bogus = tmp.path().join("does-not-exist");
        let linker = Linker::with_caps(LinkerMode::Copy, LinkCapability::COPY_ONLY);
        let r = populate_fhir_cache(&target_root, "x", "1", &bogus, &linker).await;
        assert!(r.is_err());
    }
}
