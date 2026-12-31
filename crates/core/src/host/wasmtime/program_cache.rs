//! Each program owns one Wasmtime cache, including both engine lanes and worker statistics.
use super::wasmtime_config;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use spacetimedb_sats::hash::Hash;
use std::collections::HashSet;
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

// Only the crates.io compiler directory used by the pinned release has a
// known layout. Other compiler versions and local builds stay untouched.
const LEGACY_COMPILER: &str = "wasmtime-48.0.10";

pub(crate) struct LegacyCache<'a> {
    root: &'a Path,
    compiler: PathBuf,
    engines: [Engine; 2],
}

impl<'a> LegacyCache<'a> {
    pub(crate) fn open(root: &'a Path) -> anyhow::Result<Option<Self>> {
        let compiler = root.join("modules").join(LEGACY_COMPILER);
        if !compiler.try_exists()? || !compiler.symlink_metadata()?.is_dir() {
            return Ok(None);
        }
        Ok(Some(Self {
            root,
            compiler,
            engines: [
                Engine::new(&wasmtime_config(false))?,
                Engine::new(&wasmtime_config(true))?,
            ],
        }))
    }

    // Move only exact matches. A different ISA or module version can leave
    // a perfectly valid entry here for reuse on the original host.
    pub(crate) fn relocate(&self, hash: Hash, bytes: &[u8]) -> anyhow::Result<()> {
        anyhow::ensure!(
            spacetimedb_sats::hash::hash_bytes(bytes) == hash,
            "invalid stored program {hash}"
        );
        let dest = directory(self.root, hash).join("modules").join(LEGACY_COMPILER);
        for engine in &self.engines {
            let key = legacy_key(engine, bytes);
            for name in [key.clone(), format!("{key}.stats")] {
                let path = self.compiler.join(&name);
                if path.try_exists()? && path.symlink_metadata()?.is_file() {
                    fs::create_dir_all(&dest)?;
                    fs::rename(path, dest.join(name))?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> std::io::Result<()> {
        for dir in [self.compiler, self.root.join("modules")] {
            if fs::read_dir(&dir)?.next().is_none() {
                fs::remove_dir(dir)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spacetimedb_sats::hash::hash_bytes;

    #[test]
    fn legacy_entries_from_another_configuration_remain_cache_hits() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let wasm = b"\0asm\x01\0\0\0";
        let hash = hash_bytes(wasm);
        let mut config = wasmtime::CacheConfig::new();
        config.with_directory(root.path());
        let cache = wasmtime::Cache::new(config)?;
        let mut original = wasmtime_config(false);
        original
            .cranelift_opt_level(wasmtime::OptLevel::None)
            .cache(Some(cache.clone()));
        let engine = Engine::new(&original)?;
        wasmtime::Module::new(&engine, wasm)?;
        assert_eq!(cache.cache_misses(), 1);
        let key = legacy_key(&engine, wasm);
        let current = Engine::new(wasmtime_config(false).cache(Some(cache.clone())))?;
        assert_ne!(key, legacy_key(&current, wasm));
        wasmtime::Module::new(&current, wasm)?;
        assert_eq!(cache.cache_misses(), 2);

        let legacy = LegacyCache::open(root.path())?.unwrap();
        legacy.relocate(hash, wasm)?;
        legacy.finish()?;
        assert!(directory(root.path(), hash)
            .join("modules")
            .join(LEGACY_COMPILER)
            .join(legacy_key(&current, wasm))
            .is_file());
        let reopened = Engine::new(&original)?;
        wasmtime::Module::new(&reopened, wasm)?;
        assert_eq!(cache.cache_hits(), 1);
        assert_eq!(cache.cache_misses(), 2);
        Ok(())
    }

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
        let legacy = LegacyCache::open(root.path())?.unwrap();
        legacy.relocate(hash, live)?;
        legacy.relocate(hash_bytes(dead), dead)?;
        legacy.finish()?;
        retain(root.path(), &HashSet::from([hash]))?;
        assert!(!directory(root.path(), hash_bytes(dead)).exists());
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
