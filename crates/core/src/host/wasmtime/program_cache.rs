//! Each program owns one Wasmtime cache, including both engine lanes and worker statistics.
use super::wasmtime_config;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use spacetimedb_sats::hash::Hash;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::hash::{Hash as _, Hasher};
use std::path::{Path, PathBuf};
use wasmtime::Engine;

pub(crate) fn directory(root: &Path, hash: Hash) -> PathBuf {
    root.join("programs").join(hash.to_string())
}

pub(crate) fn retain(root: &Path, live: &HashSet<Hash>) -> std::io::Result<()> {
    let programs = root.join("programs");
    if !programs.try_exists()? {
        return Ok(());
    }
    for entry in fs::read_dir(programs)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(hash) = name.to_str().and_then(|s| Hash::from_hex(s).ok()) else {
            continue;
        };
        if entry.file_type()?.is_dir() && name == hash.to_string().as_str() && !live.contains(&hash) {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

// Wasmtime 48 CodeBuilder::compile_cached hashes the engine environment, the
// module, and the optional DWARF package and intrinsics import (both absent).
// Only upgrading an old shared cache depends on this format.
fn legacy_key(engine: &Engine, wasm: &[u8]) -> String {
    struct DigestWriter(Sha256);
    impl Hasher for DigestWriter {
        fn finish(&self) -> u64 {
            unreachable!("Wasmtime's SHA-256 writer only accepts writes")
        }
        fn write(&mut self, bytes: &[u8]) {
            self.0.update(bytes);
        }
    }
    let mut writer = DigestWriter(Sha256::new());
    (
        engine.precompile_compatibility_hash(),
        wasm,
        None::<&[u8]>,
        None::<&str>,
    )
        .hash(&mut writer);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(writer.0.finalize())
}

/// Relocate live entries before retiring the old cache, only at exclusive startup.
/// Renames within the data directory make an interrupted conversion resumable.
pub(crate) fn migrate(root: &Path, programs: &HashMap<Hash, Box<[u8]>>) -> anyhow::Result<()> {
    let old = root.join("modules");
    let mut owners = HashMap::new();
    for lane in [false, true] {
        let engine = Engine::new(&wasmtime_config(lane))?;
        for (&hash, bytes) in programs {
            owners.insert(legacy_key(&engine, bytes), hash);
        }
    }
    for compiler in fs::read_dir(&old)? {
        let compiler = compiler?;
        if !compiler.file_type()?.is_dir() || !compiler.file_name().as_encoded_bytes().starts_with(b"wasmtime-") {
            continue;
        }
        for file in fs::read_dir(compiler.path())? {
            let file = file?;
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            let key = name.strip_suffix(".stats").unwrap_or(name);
            if !file.file_type()?.is_file()
                || key.len() != 43
                || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            {
                continue;
            }
            if let Some(&hash) = owners.get(key) {
                let dest = directory(root, hash).join("modules").join(compiler.file_name());
                fs::create_dir_all(&dest)?;
                fs::rename(file.path(), dest.join(name))?;
            } else {
                fs::remove_file(file.path())?;
            }
        }
        if fs::read_dir(compiler.path())?.next().is_none() {
            fs::remove_dir(compiler.path())?;
        }
    }
    if fs::read_dir(&old)?.next().is_none() {
        fs::remove_dir(old)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use spacetimedb_sats::hash::hash_bytes;

    #[test]
    fn legacy_entries_follow_their_program() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let live = b"\0asm\x01\0\0\0";
        let dead = b"\0asm\x01\0\0\0\0\x01\0";
        let hash = hash_bytes(live);
        let cache = |path| {
            let mut config = wasmtime::CacheConfig::new();
            config.with_directory(path);
            wasmtime::Cache::new(config)
        };
        for lane in [false, true] {
            // Snapshot just the two finished artifacts while Wasmtime still owns
            // its worker and may be updating statistics in the source directory.
            let source = tempfile::tempdir()?;
            let old = cache(source.path().to_owned())?;
            let engine = Engine::new(wasmtime_config(lane).cache(Some(old)))?;
            wasmtime::Module::new(&engine, live)?;
            wasmtime::Module::new(&engine, dead)?;
            for compiler in fs::read_dir(source.path().join("modules"))? {
                let compiler = compiler?;
                let dest = root.path().join("modules").join(compiler.file_name());
                fs::create_dir_all(&dest)?;
                for bytes in [live.as_slice(), dead.as_slice()] {
                    let key = legacy_key(&engine, bytes);
                    fs::copy(compiler.path().join(&key), dest.join(&key))?;
                    fs::write(dest.join(format!("{key}.stats")), b"fixture")?;
                }
            }
        }
        let programs = HashMap::from([(hash, live.to_vec().into_boxed_slice())]);
        migrate(root.path(), &programs)?;
        assert!(!root.path().join("modules").exists());
        let moved = cache(directory(root.path(), hash))?;
        for lane in [false, true] {
            let engine = Engine::new(wasmtime_config(lane).cache(Some(moved.clone())))?;
            wasmtime::Module::new(&engine, live)?;
            assert_eq!(moved.cache_misses(), 0);
            let key = legacy_key(&engine, dead);
            for compiler in fs::read_dir(directory(root.path(), hash).join("modules"))? {
                let dir = compiler?.path();
                assert!(!dir.join(&key).exists());
                assert!(!dir.join(format!("{key}.stats")).exists());
                assert!(dir.join(format!("{}.stats", legacy_key(&engine, live))).exists());
            }
        }
        assert_eq!(moved.cache_hits(), 2);
        Ok(())
    }
}
