use async_trait::async_trait;
use spacetimedb_lib::{hash_bytes, Hash};
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::Path;
use std::path::PathBuf;
use tokio::fs;
use tokio::io::AsyncWriteExt;

use super::ExternalStorage;

/// A simple [`ExternalStorage`] that stores programs in the filesystem.
#[derive(Clone, Debug)]
pub struct DiskStorage {
    base: PathBuf,
}

impl DiskStorage {
    pub async fn new(base: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&base).await?;
        Ok(Self { base })
    }

    fn object_path(&self, h: &Hash) -> PathBuf {
        let hex = h.to_hex();
        let (pre, suf) = hex.split_at(2);
        let mut path = self.base.clone();
        path.extend([pre, suf]);
        path
    }

    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn get(&self, key: &Hash) -> io::Result<Option<Box<[u8]>>> {
        let path = self.object_path(key);
        match fs::read(path).await {
            Ok(bytes) => {
                let actual_hash = hash_bytes(&bytes);
                if actual_hash == *key {
                    Ok(Some(bytes.into()))
                } else {
                    log::error!("hash mismatch: {actual_hash} stored at {key}");
                    if let Err(e) = self.prune(key).await {
                        log::warn!("prune error: {e}");
                    }
                    Ok(None)
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    #[tracing::instrument(level = "trace", skip(self, value))]
    pub async fn put(&self, value: &[u8]) -> io::Result<Hash> {
        let h = hash_bytes(value);
        let path = self.object_path(&h);
        fs::create_dir_all(path.parent().expect("object path must have a parent")).await?;

        // to ensure it doesn't conflict with a concurrent call to put() - suffix with nanosecond timestamp
        let ts = std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos();
        let tmp = path.with_extension(format!("tmp{ts}"));
        {
            let mut f = fs::File::options().write(true).create_new(true).open(&tmp).await?;
            f.write_all(value).await?;
            f.sync_data().await?;
        }

        fs::rename(tmp, path).await?;

        Ok(h)
    }

    #[tracing::instrument(level = "trace", skip(self))]
    pub async fn prune(&self, key: &Hash) -> anyhow::Result<()> {
        Ok(fs::remove_file(self.object_path(key)).await?)
    }
}

#[async_trait]
impl ExternalStorage for DiskStorage {
    async fn lookup(&self, program_hash: Hash) -> anyhow::Result<Option<Box<[u8]>>> {
        self.get(&program_hash).await.map_err(Into::into)
    }
}

impl DiskStorage {
    /// The standalone collector holds publication and migration off through this sweep.
    pub fn retain_programs(
        &self,
        live: &HashSet<Hash>,
        cache: &Path,
        legacy: Option<HashMap<Hash, Box<[u8]>>>,
    ) -> anyhow::Result<()> {
        use super::wasmtime::program_cache;
        use std::fs;
        let migration = if let Some(programs) = legacy {
            let migration = program_cache::LegacyCache::open(cache)?;
            if let Some(old) = &migration {
                for hash in live {
                    if let Some(bytes) = programs.get(hash) {
                        old.relocate(*hash, bytes)?;
                    } else {
                        old.relocate(*hash, &fs::read(self.object_path(hash))?)?;
                    }
                }
            }
            migration
        } else {
            None
        };
        for shard in fs::read_dir(&self.base)? {
            let shard = shard?;
            if !shard.file_type()?.is_dir() || shard.file_name().len() != 2 {
                continue;
            }
            for object in fs::read_dir(shard.path())? {
                let object = object?;
                if !object.file_type()?.is_file() {
                    continue;
                }
                let mut name = shard.file_name();
                name.push(object.file_name());
                let Some(hash) = name.to_str().and_then(|s| Hash::from_hex(s).ok()) else {
                    continue;
                };
                if live.contains(&hash) || object.path() != self.object_path(&hash) {
                    continue;
                }
                // Claim matching legacy artifacts before losing the bytes
                // needed to identify them. Process one disk object at a time.
                if let Some(old) = &migration {
                    old.relocate(hash, &fs::read(object.path())?)?;
                }
                fs::remove_file(object.path())?;
            }
        }
        if let Some(old) = migration {
            old.finish()?;
        }
        // A crash can leave only the compiled artifact. Sweep its namespace independently.
        program_cache::retain(cache, live)?;
        Ok(())
    }
}
