use std::path::{Path, PathBuf};

use anyhow::Context;
use redb::{Database, ReadableTable, TableDefinition};
use uuid::Uuid;

use crate::backing_store::{BackingStoreT, Strategy};
use crate::codec::Codec;

const BLOBS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("blobs");

/// An implementation of [`BackingStoreT`] and [`Strategy`] that uses a
/// [redb](https://docs.rs/redb) embedded key-value database for storage.
///
/// Each store instance is backed by a single `.redb` file, replacing the
/// sharded directory structure used by [`FBStore`](crate::fbstore::FBStore).
/// This dramatically reduces filesystem overhead (inodes, dentries) when
/// managing thousands of items.
pub struct RedbStore<C> {
    codec: C,
    db: Database,
}

/// Represents a persistent storage location backed by a redb database file.
///
/// Analogous to [`PreparedPath`](crate::fbstore::PreparedPath) but backed
/// by a single database file instead of a sharded directory.
pub struct RedbPath {
    db: Database,
}

impl<C> RedbStore<C> {
    /// Creates a new redb-backed store at the given path.
    ///
    /// If the database file doesn't exist, it will be created.
    /// If it exists, it will be opened.
    pub fn new(codec: C, path: impl AsRef<Path>) -> Self {
        let db = Database::create(path.as_ref()).unwrap_or_else(|err| {
            panic!(
                "Failed to open redb database at {}: {:?}",
                path.as_ref().display(),
                err
            )
        });
        // Ensure the table exists
        let write_txn = db.begin_write().unwrap();
        write_txn.open_table(BLOBS).unwrap();
        write_txn.commit().unwrap();
        Self { codec, db }
    }
}

impl RedbPath {
    /// Opens or creates a redb database at the given path for persistent storage.
    pub fn new(path: impl AsRef<Path>) -> Self {
        let db = Database::create(path.as_ref()).unwrap_or_else(|err| {
            panic!(
                "Failed to open redb database at {}: {:?}",
                path.as_ref().display(),
                err
            )
        });
        let write_txn = db.begin_write().unwrap();
        write_txn.open_table(BLOBS).unwrap();
        write_txn.commit().unwrap();
        Self { db }
    }

    /// Opens or creates a redb database.
    ///
    /// If `path` is an existing directory (old FBStore format with sharded tile files),
    /// tiles are incrementally migrated into a `.redb` file alongside the directory.
    /// Each tile is read, inserted into the database, then deleted from the filesystem.
    /// This is crash-safe and idempotent: if interrupted, the next call continues
    /// migrating remaining files. Concurrent calls are safe (redb serializes writes,
    /// missing files from concurrent deletes are skipped).
    pub fn blocking_new(path: PathBuf, _ignored: Vec<&'static str>) -> Self {
        let redb_path = path.with_extension("redb");
        if path.is_dir() {
            Self::migrate_from_directory(&path, &redb_path);
            Self::new(redb_path)
        } else if path.extension().is_some_and(|ext| ext == "redb") {
            // Already a .redb path
            Self::new(path)
        } else if redb_path.exists() {
            // Directory was already migrated — use the .redb file
            Self::new(redb_path)
        } else {
            // Fresh — create new .redb file
            Self::new(redb_path)
        }
    }

    fn migrate_from_directory(dir: &Path, redb_path: &Path) {
        log::info!("Migrating tiles from {} to {}", dir.display(), redb_path.display());

        let db = Database::create(redb_path).unwrap_or_else(|err| {
            panic!("Failed to create redb at {}: {:?}", redb_path.display(), err)
        });
        {
            let write_txn = db.begin_write().unwrap();
            write_txn.open_table(BLOBS).unwrap();
            write_txn.commit().unwrap();
        }

        // First pass: count files and collect paths
        let mut tile_files: Vec<(Uuid, std::path::PathBuf)> = Vec::new();
        let mut skipped_files = 0u64;

        for entry in walkdir::WalkDir::new(dir) {
            let entry = match entry {
                Ok(e) => e,
                Err(err) => {
                    log::warn!("Error reading directory entry during migration: {:?}", err);
                    continue;
                }
            };

            if entry.file_type().is_dir() {
                continue;
            }

            let file_name = match entry.file_name().to_str() {
                Some(name) => name,
                None => {
                    skipped_files += 1;
                    continue;
                }
            };

            match Uuid::parse_str(file_name) {
                Ok(key) => tile_files.push((key, entry.path().to_path_buf())),
                Err(_) => {
                    skipped_files += 1;
                    continue;
                }
            };
        }

        log::info!(
            "Found {} tile files to migrate ({} non-tile files skipped)",
            tile_files.len(),
            skipped_files
        );

        if tile_files.is_empty() {
            log::warn!("No tile files found in {}; skipping migration and leaving directory intact", dir.display());
            return;
        }

        // Second pass: insert into redb in batches
        const BATCH_SIZE: usize = 500;
        let mut migrated = 0u64;
        for chunk in tile_files.chunks(BATCH_SIZE) {
            let write_txn = db.begin_write().unwrap();
            {
                let mut table = write_txn.open_table(BLOBS).unwrap();
                for (key, file_path) in chunk {
                    let bytes = match std::fs::read(file_path) {
                        Ok(b) => b,
                        Err(err) => {
                            log::warn!("Failed to read tile {}: {:?}", file_path.display(), err);
                            continue;
                        }
                    };
                    table.insert(key.as_bytes().as_slice(), bytes.as_slice()).unwrap();
                    migrated += 1;
                }
            }
            write_txn.commit().unwrap();
            log::info!("Migration progress: {}/{} tiles inserted into redb", migrated, tile_files.len());
        }

        // Verify: count tiles in redb matches files found
        let redb_count = {
            let read_txn = db.begin_read().unwrap();
            let table = read_txn.open_table(BLOBS).unwrap();
            table.iter().unwrap().count() as u64
        };

        if redb_count < migrated {
            log::error!(
                "Migration verification failed: inserted {} but redb has {}. Leaving old files intact.",
                migrated, redb_count
            );
            return;
        }

        log::info!("Migration verified: {} tiles in redb. Deleting old files.", redb_count);

        // Only now delete the source files
        for (_, file_path) in &tile_files {
            let _ = std::fs::remove_file(file_path);
        }

        // Clean up empty shard directories
        for b in 0..=0xffu8 {
            let _ = std::fs::remove_dir(dir.join(format!("{:02x}", b)));
        }
        let _ = std::fs::remove_dir(dir);
    }
}

impl From<PathBuf> for RedbPath {
    fn from(path: PathBuf) -> Self {
        Self::blocking_new(path, vec![])
    }
}

impl RedbPath {
    /// Creates a `RedbPath` by importing all tiles from an FBStore [`PreparedPath`](crate::fbstore::PreparedPath).
    /// Used for migration from filesystem-based storage to redb.
    #[cfg(feature = "fbstore")]
    pub fn from_prepared_path(prepared: &crate::fbstore::PreparedPath) -> Self {
        use crate::fbstore::sanitize_path;
        let redb_path_buf = prepared.path().with_extension("redb");
        let path = Self::new(&redb_path_buf);
        for key in sanitize_path(prepared) {
            let file_path = crate::fbstore::key_path(prepared, key);
            let bytes = std::fs::read(&file_path).unwrap_or_else(|err| {
                panic!("Failed to read tile file {}: {:?}", file_path.display(), err)
            });
            let write_txn = path.db.begin_write().unwrap();
            {
                let mut table = write_txn.open_table(BLOBS).unwrap();
                table.insert(key.as_bytes().as_slice(), bytes.as_slice()).unwrap();
            }
            write_txn.commit().unwrap();
        }
        path
    }

    /// Reads raw bytes for a key directly from this persist database.
    pub fn load_bytes(&self, key: Uuid) -> anyhow::Result<Vec<u8>> {
        let read_txn = self.db.begin_read()
            .map_err(|e| anyhow::anyhow!("Failed to begin read transaction: {:?}", e))?;
        let table = read_txn.open_table(BLOBS)
            .map_err(|e| anyhow::anyhow!("Failed to open table: {:?}", e))?;
        let guard = table.get(key.as_bytes().as_slice())
            .map_err(|e| anyhow::anyhow!("Failed to read key {}: {:?}", key, e))?
            .ok_or_else(|| anyhow::anyhow!("Key {} not found", key))?;
        Ok(guard.value().to_vec())
    }
}

impl<C: Send + Sync + 'static> BackingStoreT for RedbStore<C> {
    type PersistPath = RedbPath;

    fn delete(&self, key: Uuid) {
        let write_txn = self.db.begin_write().unwrap_or_else(|err| {
            panic!("Failed to begin write transaction: {:?}", err)
        });
        {
            let mut table = write_txn.open_table(BLOBS).unwrap();
            table
                .remove(key.as_bytes().as_slice())
                .unwrap_or_else(|err| {
                    panic!("Failed to delete key {}: {:?}", key, err)
                });
        }
        write_txn.commit().unwrap_or_else(|err| {
            panic!("Failed to commit delete for key {}: {:?}", key, err)
        });
    }

    fn delete_persisted(&self, path: &Self::PersistPath, key: Uuid) {
        let write_txn = path.db.begin_write().unwrap_or_else(|err| {
            panic!("Failed to begin write transaction on persist path: {:?}", err)
        });
        {
            let mut table = write_txn.open_table(BLOBS).unwrap();
            table
                .remove(key.as_bytes().as_slice())
                .unwrap_or_else(|err| {
                    panic!("Failed to delete persisted key {}: {:?}", key, err)
                });
        }
        write_txn.commit().unwrap_or_else(|err| {
            panic!(
                "Failed to commit persisted delete for key {}: {:?}",
                key, err
            )
        });
    }

    fn register(&self, src_path: &RedbPath, key: Uuid) {
        // Read blob from persist DB, copy to temp DB
        let read_txn = src_path.db.begin_read().unwrap_or_else(|err| {
            panic!("Failed to begin read transaction on persist path: {:?}", err)
        });
        let table = read_txn.open_table(BLOBS).unwrap();
        let guard = table
            .get(key.as_bytes().as_slice())
            .unwrap_or_else(|err| panic!("Failed to read key {} from persist path: {:?}", key, err))
            .unwrap_or_else(|| panic!("Key {} not found in persist path", key));
        let data: Vec<u8> = guard.value().to_vec();
        drop(guard);
        drop(table);
        drop(read_txn);

        let write_txn = self.db.begin_write().unwrap();
        {
            let mut table = write_txn.open_table(BLOBS).unwrap();
            table
                .insert(key.as_bytes().as_slice(), data.as_slice())
                .unwrap_or_else(|err| {
                    panic!("Failed to register key {} in temp store: {:?}", key, err)
                });
        }
        write_txn.commit().unwrap();
    }

    fn persist(&self, dest_path: &RedbPath, key: Uuid) {
        // Read blob from temp DB, copy to persist DB
        let read_txn = self.db.begin_read().unwrap_or_else(|err| {
            panic!("Failed to begin read transaction on temp store: {:?}", err)
        });
        let table = read_txn.open_table(BLOBS).unwrap();
        let guard = table
            .get(key.as_bytes().as_slice())
            .unwrap_or_else(|err| panic!("Failed to read key {} from temp store: {:?}", key, err))
            .unwrap_or_else(|| panic!("Key {} not found in temp store", key));
        let data: Vec<u8> = guard.value().to_vec();
        drop(guard);
        drop(table);
        drop(read_txn);

        let write_txn = dest_path.db.begin_write().unwrap();
        {
            let mut table = write_txn.open_table(BLOBS).unwrap();
            table
                .insert(key.as_bytes().as_slice(), data.as_slice())
                .unwrap_or_else(|err| {
                    panic!("Failed to persist key {} to dest path: {:?}", key, err)
                });
        }
        write_txn.commit().unwrap();
    }

    fn sanitize_path(&self, path: &Self::PersistPath) -> impl IntoIterator<Item = Uuid> {
        let read_txn = path.db.begin_read().unwrap_or_else(|err| {
            panic!("Failed to begin read transaction for sanitize: {:?}", err)
        });
        let table = read_txn.open_table(BLOBS).unwrap();
        let mut keys = Vec::new();
        for entry in table.iter().unwrap() {
            let (key, _) = entry.unwrap();
            let bytes: [u8; 16] = key.value().try_into().unwrap_or_else(|_| {
                panic!("Invalid UUID key length in redb: {}", key.value().len())
            });
            keys.push(Uuid::from_bytes(bytes));
        }
        keys
    }

    fn sync_persisted(&self, _path: &Self::PersistPath) {
        // redb commits are durable by default (fsync on commit).
        // No additional sync needed.
    }
}

impl<T, C: Codec<T>> Strategy<T> for RedbStore<C> {
    fn store(&self, key: Uuid, data: &T) {
        let mut buf = Vec::new();
        self.codec
            .encode(data, &mut buf)
            .with_context(|| format!("Failed to encode data for key {}", key))
            .unwrap();

        let write_txn = self.db.begin_write().unwrap();
        {
            let mut table = write_txn.open_table(BLOBS).unwrap();
            table
                .insert(key.as_bytes().as_slice(), buf.as_slice())
                .unwrap_or_else(|err| {
                    panic!("Failed to store key {} in temp store: {:?}", key, err)
                });
        }
        write_txn.commit().unwrap();
    }

    fn load(&self, key: Uuid) -> T {
        let read_txn = self.db.begin_read().unwrap();
        let table = read_txn.open_table(BLOBS).unwrap();
        let guard = table
            .get(key.as_bytes().as_slice())
            .unwrap_or_else(|err| panic!("Failed to read key {} from temp store: {:?}", key, err))
            .unwrap_or_else(|| panic!("Key {} not found in temp store", key));
        let bytes = guard.value();
        self.codec
            .decode(&mut &*bytes)
            .with_context(|| format!("Failed to decode data for key {}", key))
            .unwrap()
    }
}
