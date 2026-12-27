//! Process-shared compiled code for short-lived schema inspectors on Unix.
use nix::fcntl::{openat, renameat, OFlag};
use nix::sys::stat::Mode;
use nix::unistd::{geteuid, unlinkat, UnlinkatFlags};
use sha2::{Digest, Sha256};
use std::fs::{DirBuilder, File};
use std::hash::{Hash, Hasher};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use wasmtime::{Engine, Module};

#[derive(Default)]
struct Fingerprint(Sha256);

impl Hasher for Fingerprint {
    fn write(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(&self) -> u64 {
        u64::from_le_bytes(self.0.clone().finalize()[..8].try_into().unwrap())
    }
}

fn key(engine: &Engine, wasm: &[u8]) -> String {
    // Wasmtime hashes the target triple, compiler and ISA flags, tunables,
    // Wasm features, wmemcheck and full crate version with the default version strategy.
    let mut fingerprint = Fingerprint::default();
    engine.precompile_compatibility_hash().hash(&mut fingerprint);
    format!("{:x}-{:x}", Sha256::digest(wasm), fingerprint.0.finalize())
}

fn check_private(file: &File, directory: bool) -> io::Result<()> {
    let meta = file.metadata()?;
    let kind = if directory {
        meta.is_dir()
    } else {
        meta.is_file() && meta.nlink() == 1
    };
    if !kind || meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "untrusted schema cache entry",
        ));
    }
    Ok(())
}

struct Entry {
    dir: File,
    key: String,
    _lock: File,
}

const SAFE_OPEN: OFlag = OFlag::O_NOFOLLOW.union(OFlag::O_CLOEXEC).union(OFlag::O_NONBLOCK);

impl Entry {
    fn lock(path: &Path, key: String) -> io::Result<Self> {
        DirBuilder::new().recursive(true).mode(0o700).create(path)?;
        let dir = File::options()
            .read(true)
            .custom_flags((SAFE_OPEN | OFlag::O_DIRECTORY).bits())
            .open(path)?;
        check_private(&dir, true)?;
        // Resolve every name relative to this verified directory, even across renames.
        let lock = File::from(openat(
            &dir,
            format!("{key}.lock").as_str(),
            SAFE_OPEN | OFlag::O_RDWR | OFlag::O_CREAT,
            Mode::from_bits_truncate(0o600),
        )?);
        check_private(&lock, false)?;
        lock.lock()?;
        Ok(Self { dir, key, _lock: lock })
    }

    fn checksum(&self, image: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(self.key.as_bytes())
            .chain_update(image)
            .finalize()
            .into()
    }

    fn load(&self, engine: &Engine) -> Option<Module> {
        let fd = openat(&self.dir, self.key.as_str(), SAFE_OPEN | OFlag::O_RDONLY, Mode::empty()).ok()?;
        let mut file = File::from(fd);
        check_private(&file, false).ok()?;
        let mut checksum = [0; 32];
        file.read_exact(&mut checksum).ok()?;
        let mut image = Vec::new();
        file.read_to_end(&mut image).ok()?;
        if self.checksum(&image) != checksum {
            return None;
        }
        // SAFETY: Only the trusted user can write this private directory and file.
        // Our writer stores only Module::serialize output, bound to the key by the
        // checksum to catch corruption. The owned copy cannot change during use.
        // Wasmtime checks the image against this engine before returning a module.
        unsafe { Module::deserialize(engine, image) }.ok()
    }

    fn publish(&self, module: &Module) -> anyhow::Result<()> {
        let image = module.serialize()?;
        let tmp = format!("{}.tmp", self.key);
        // Only the lock holder writes this name. Recover from a killed writer.
        let _ = unlinkat(&self.dir, tmp.as_str(), UnlinkatFlags::NoRemoveDir);
        let mut file = File::from(openat(
            &self.dir,
            tmp.as_str(),
            SAFE_OPEN | OFlag::O_CREAT | OFlag::O_WRONLY | OFlag::O_EXCL,
            Mode::from_bits_truncate(0o600),
        )?);
        file.write_all(&self.checksum(&image))?;
        file.write_all(&image)?;
        file.sync_all()?;
        renameat(&self.dir, tmp.as_str(), &self.dir, self.key.as_str())?;
        Ok(())
    }
}

pub(super) fn compile(engine: &Engine, wasm: &[u8], dir: &Path) -> wasmtime::Result<Module> {
    compile_with(engine, wasm, dir, || Module::new(engine, wasm))
}

fn compile_with(
    engine: &Engine,
    wasm: &[u8],
    dir: &Path,
    compile: impl FnOnce() -> wasmtime::Result<Module>,
) -> wasmtime::Result<Module> {
    let entry = match Entry::lock(dir, key(engine, wasm)) {
        Ok(entry) => entry,
        Err(error) => {
            tracing::warn!(%error, "schema cache unavailable");
            return compile();
        }
    };
    if let Some(module) = entry.load(engine) {
        return Ok(module);
    }
    let module = compile()?;
    if let Err(error) = entry.publish(&module) {
        tracing::warn!(%error, "could not store compiled schema module");
    }
    Ok(module)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, OpenOptions};
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::process::Command;

    const EMPTY: &[u8] = b"\0asm\x01\0\0\0";

    #[test]
    fn schema_extract_processes_compile_once() -> anyhow::Result<()> {
        const ROOT: &str = "STDB_TEST_INSPECTOR_CACHE";
        if let Some(dir) = std::env::var_os(ROOT) {
            let dir = Path::new(&dir);
            let engine = Engine::default();
            compile_with(&engine, EMPTY, dir, || {
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("compiles"))
                    .unwrap()
                    .write_all(b"x")
                    .unwrap();
                Module::new(&engine, EMPTY)
            })?;
            return Ok(());
        }

        let dir = tempfile::tempdir()?;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
        let exe = std::env::current_exe()?;
        let name = std::thread::current().name().unwrap().to_owned();
        let mut children = Vec::new();
        for _ in 0..4 {
            children.push(
                Command::new(&exe)
                    .args(["--exact", &name])
                    .env(ROOT, dir.path())
                    .spawn()?,
            );
        }
        for mut child in children {
            assert!(child.wait()?.success());
        }
        assert_eq!(fs::read(dir.path().join("compiles"))?, b"x");
        Ok(())
    }

    #[test]
    fn schema_extract_checks_key_and_artifact_before_deserialization() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
        let engine = Engine::default();
        let key1 = key(&engine, EMPTY);
        assert_ne!(key1, key(&engine, b"other"));
        let other_engine = Engine::new(wasmtime::Config::new().consume_fuel(true))?;
        assert_ne!(key1, key(&other_engine, EMPTY));
        let path = dir.path().join(&key1);
        let entry = Entry::lock(dir.path(), key1)?;
        let module = Module::new(&engine, EMPTY)?;
        entry.publish(&module)?;
        assert!(entry.load(&engine).is_some());
        assert!(entry.load(&other_engine).is_none());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o666))?;
        assert!(entry.load(&engine).is_none());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let other = dir.path().join("other");
        fs::rename(&path, &other)?;
        symlink(other, &path)?;
        assert!(entry.load(&engine).is_none());
        entry.publish(&module)?;
        fs::write(&path, [0; 64])?;
        assert!(entry.load(&engine).is_none());
        drop(entry);
        compile(&engine, EMPTY, dir.path())?;
        assert!(Entry::lock(dir.path(), key(&engine, EMPTY))?.load(&engine).is_some());
        Ok(())
    }
}
