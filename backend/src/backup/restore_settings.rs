//! The gateway stays closed while replacing the files. A committed restore
//! can repeat the whole group, including a write that failed after rename.
//! The immutable inputs survive until the gateway has durably reported ready.
use super::{ArchiveSettings, SETTINGS_LIMIT, apply_restore_settings, sync_directory};
use crate::db_settings::write_private_file;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

const STAGE_ERROR: &str = "could not stage restore settings";
const INVALID: &str = "restore settings are missing or invalid";
const CLEANUP_ERROR: &str = "could not remove staged restore settings";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    id: String,
    // A fixed-size array makes every presence flag mandatory, including null.
    entries: [Option<Entry>; 3],
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    len: usize,
    digest: [u8; 32],
}

fn stage_path(directory: &Path, id: &str) -> Result<PathBuf, String> {
    if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(INVALID.into());
    }
    Ok(directory.join(format!(".restore-settings-{id}")))
}

pub(crate) fn prepare(
    directory: &Path,
    id: &str,
    settings: Option<&ArchiveSettings>,
) -> Result<(), String> {
    let path = stage_path(directory, id)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path).map_err(|_| STAGE_ERROR)?;
    let stage = |name: &str, bytes: Option<&[u8]>| -> Result<Option<Entry>, String> {
        let Some(bytes) = bytes else { return Ok(None) };
        if bytes.len() > SETTINGS_LIMIT {
            return Err(INVALID.into());
        }
        write_private_file(&path.join(name), bytes).map_err(|_| STAGE_ERROR)?;
        Ok(Some(Entry {
            len: bytes.len(),
            digest: Sha256::digest(bytes).into(),
        }))
    };
    let result = (|| {
        let empty = ArchiveSettings::default();
        let settings = settings.unwrap_or(&empty);
        let manifest = Manifest {
            id: id.to_owned(),
            entries: [
                stage("recovery", settings.recovery.as_deref())?,
                stage("config", settings.config.as_deref())?,
                stage("remote", settings.remote.as_deref())?,
            ],
        };
        let bytes = serde_json::to_vec(&manifest).map_err(|_| STAGE_ERROR)?;
        write_private_file(&path.join("prepared.json"), &bytes).map_err(|_| STAGE_ERROR)?;
        sync_directory(&path)?;
        sync_directory(directory)
    })();
    if result.is_err() && cleanup(directory, id).is_err() {
        eprintln!("{CLEANUP_ERROR}");
    }
    result
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>, String> {
    let meta = path.symlink_metadata().map_err(|_| INVALID)?;
    if !meta.is_file() || meta.len() > limit as u64 {
        return Err(INVALID.into());
    }
    fs::read(path).map_err(|_| INVALID.into())
}

pub(crate) fn apply(directory: &Path, id: &str) -> Result<(), String> {
    let path = stage_path(directory, id)?;
    if !path.symlink_metadata().is_ok_and(|meta| meta.is_dir()) {
        return Err(INVALID.into());
    }
    // Once live writes are possible, even a missing receipt must not be
    // mistaken for a rollback. Persist this boundary before the first write.
    let manifest = path.join("applying.json");
    if !manifest.try_exists().map_err(|_| INVALID)? {
        fs::rename(path.join("prepared.json"), &manifest).map_err(|_| INVALID)?;
    }
    sync_directory(&path)?;
    let manifest: Manifest =
        serde_json::from_slice(&read_file(&manifest, 4096)?).map_err(|_| INVALID)?;
    if manifest.id != id {
        return Err(INVALID.into());
    }
    let load = |name: &str, entry: Option<Entry>| -> Result<Option<Vec<u8>>, String> {
        let file = path.join(name);
        let Some(entry) = entry else {
            if file.try_exists().map_err(|_| INVALID)? {
                return Err(INVALID.into());
            }
            return Ok(None);
        };
        let bytes = read_file(&file, SETTINGS_LIMIT)?;
        if bytes.len() != entry.len || <[u8; 32]>::from(Sha256::digest(&bytes)) != entry.digest {
            return Err(INVALID.into());
        }
        Ok(Some(bytes))
    };
    // Validate all present inputs before replacing any destination. Missing
    // archive entries keep their local values, even across repeated starts.
    let [recovery, config, remote] = manifest.entries;
    let settings = ArchiveSettings {
        recovery: load("recovery", recovery)?,
        config: load("config", config)?,
        remote: load("remote", remote)?,
    };
    apply_restore_settings(directory, &settings)?;
    sync_directory(directory)
}

pub(crate) fn discard_uncommitted(directory: &Path, id: &str) -> Result<(), String> {
    let path = stage_path(directory, id)?;
    if path
        .join("applying.json")
        .try_exists()
        .map_err(|_| INVALID)?
    {
        return Err(
            "restore settings were being applied but the database receipt is missing".into(),
        );
    }
    cleanup(directory, id)
}

pub(crate) fn cleanup(directory: &Path, id: &str) -> Result<(), String> {
    let path = stage_path(directory, id)?;
    match fs::remove_dir_all(path) {
        Ok(()) => sync_directory(directory),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(CLEANUP_ERROR.into()),
    }
}
