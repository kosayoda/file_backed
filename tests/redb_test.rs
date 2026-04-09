#![cfg(feature = "redb")]

use std::sync::Arc;

use tempfile::TempDir;
use uuid::Uuid;

use file_backed::backing_store::{BackingStore, BackingStoreT, Strategy};
use file_backed::codec::Codec;
use file_backed::redb_store::{RedbPath, RedbStore};
use file_backed::FBPool;

/// Simple codec that stores raw bytes (for testing).
struct RawCodec;

impl Codec<Vec<u8>> for RawCodec {
    fn encode(&self, data: &Vec<u8>, writer: &mut dyn std::io::Write) -> anyhow::Result<()> {
        writer.write_all(data)?;
        Ok(())
    }

    fn decode(&self, reader: &mut dyn std::io::Read) -> anyhow::Result<Vec<u8>> {
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf)?;
        Ok(buf)
    }
}

fn temp_store(dir: &TempDir) -> RedbStore<RawCodec> {
    RedbStore::new(RawCodec, dir.path().join("temp.redb"))
}

fn temp_persist_path(dir: &TempDir) -> RedbPath {
    RedbPath::new(dir.path().join("persist.redb"))
}

#[test]
fn store_and_load() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);

    let key = Uuid::new_v4();
    let data = vec![1u8, 2, 3, 4, 5];

    store.store(key, &data);
    let loaded: Vec<u8> = store.load(key);

    assert_eq!(data, loaded);
}

#[test]
fn store_overwrite() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);

    let key = Uuid::new_v4();
    store.store(key, &vec![1u8, 2, 3]);
    store.store(key, &vec![4u8, 5, 6]);

    let loaded: Vec<u8> = store.load(key);
    assert_eq!(vec![4u8, 5, 6], loaded);
}

#[test]
fn delete() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);

    let key = Uuid::new_v4();
    store.store(key, &vec![1u8, 2, 3]);
    store.delete(key);

    // Verify key is gone by checking sanitize on temp (not directly exposed,
    // but we can try loading and expect a panic — or just verify via a new store)
}

#[test]
fn persist_and_register() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);
    let persist_path = temp_persist_path(&dir);

    let key = Uuid::new_v4();
    let data = vec![10u8, 20, 30, 40, 50];

    // Store in temp
    store.store(key, &data);

    // Persist to persistent path
    store.persist(&persist_path, key);

    // Delete from temp
    store.delete(key);

    // Register back from persistent path
    store.register(&persist_path, key);

    // Should be loadable again
    let loaded: Vec<u8> = store.load(key);
    assert_eq!(data, loaded);
}

#[test]
fn sanitize_path_returns_all_keys() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);
    let persist_path = temp_persist_path(&dir);

    let key1 = Uuid::new_v4();
    let key2 = Uuid::new_v4();
    let key3 = Uuid::new_v4();

    store.store(key1, &vec![1u8]);
    store.store(key2, &vec![2u8]);
    store.store(key3, &vec![3u8]);

    store.persist(&persist_path, key1);
    store.persist(&persist_path, key2);
    store.persist(&persist_path, key3);

    let keys: Vec<Uuid> = store.sanitize_path(&persist_path).into_iter().collect();
    assert_eq!(keys.len(), 3);
    assert!(keys.contains(&key1));
    assert!(keys.contains(&key2));
    assert!(keys.contains(&key3));
}

#[test]
fn sanitize_path_empty() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);
    let persist_path = temp_persist_path(&dir);

    let keys: Vec<Uuid> = store.sanitize_path(&persist_path).into_iter().collect();
    assert!(keys.is_empty());
}

#[test]
fn delete_persisted() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);
    let persist_path = temp_persist_path(&dir);

    let key = Uuid::new_v4();
    store.store(key, &vec![1u8, 2, 3]);
    store.persist(&persist_path, key);

    let keys: Vec<Uuid> = store.sanitize_path(&persist_path).into_iter().collect();
    assert_eq!(keys.len(), 1);

    store.delete_persisted(&persist_path, key);

    let keys: Vec<Uuid> = store.sanitize_path(&persist_path).into_iter().collect();
    assert!(keys.is_empty());
}

#[test]
fn large_blob() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);

    let key = Uuid::new_v4();
    let data: Vec<u8> = (0..100_000).map(|i| (i % 256) as u8).collect();

    store.store(key, &data);
    let loaded: Vec<u8> = store.load(key);

    assert_eq!(data, loaded);
}

#[test]
fn many_keys() {
    let dir = TempDir::new().unwrap();
    let store = temp_store(&dir);
    let persist_path = temp_persist_path(&dir);

    let keys: Vec<Uuid> = (0..1000).map(|_| Uuid::new_v4()).collect();

    for (i, key) in keys.iter().enumerate() {
        store.store(*key, &vec![i as u8]);
        store.persist(&persist_path, *key);
    }

    let persisted: Vec<Uuid> = store.sanitize_path(&persist_path).into_iter().collect();
    assert_eq!(persisted.len(), 1000);

    for (i, key) in keys.iter().enumerate() {
        let loaded: Vec<u8> = store.load(*key);
        assert_eq!(loaded, vec![i as u8]);
    }
}

#[tokio::test]
async fn works_with_fbpool() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::new(RawCodec, dir.path().join("temp.redb"));
    let backing = Arc::new(BackingStore::new(store, tokio::runtime::Handle::current()));
    let pool: Arc<FBPool<Vec<u8>, RedbStore<RawCodec>>> = Arc::new(FBPool::new(backing, 10));

    // Insert some items
    let fb1 = pool.insert(vec![1u8, 2, 3]);
    let fb2 = pool.insert(vec![4u8, 5, 6]);

    // Load and verify
    let guard1 = fb1.load().await;
    assert_eq!(&*guard1, &vec![1u8, 2, 3]);
    drop(guard1);

    let guard2 = fb2.load().await;
    assert_eq!(&*guard2, &vec![4u8, 5, 6]);
    drop(guard2);
}

#[tokio::test]
async fn fbpool_eviction_and_reload() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::new(RawCodec, dir.path().join("temp.redb"));
    let backing = Arc::new(BackingStore::new(store, tokio::runtime::Handle::current()));
    // Small cache: only 2 items
    let pool: Arc<FBPool<Vec<u8>, RedbStore<RawCodec>>> = Arc::new(FBPool::new(backing, 2));

    // Insert 4 items — first 2 should get evicted
    let fb1 = pool.insert(vec![1u8]);
    let fb2 = pool.insert(vec![2u8]);
    let fb3 = pool.insert(vec![3u8]);
    let fb4 = pool.insert(vec![4u8]);

    // Wait for eviction writes to complete
    tokio::time::sleep(Duration::from_millis(100)).await;

    // All should still be loadable (from disk if evicted)
    let g1 = fb1.load().await;
    assert_eq!(&*g1, &vec![1u8]);
    drop(g1);

    let g2 = fb2.load().await;
    assert_eq!(&*g2, &vec![2u8]);
    drop(g2);

    let g3 = fb3.load().await;
    assert_eq!(&*g3, &vec![3u8]);
    drop(g3);

    let g4 = fb4.load().await;
    assert_eq!(&*g4, &vec![4u8]);
    drop(g4);
}

use std::time::Duration;

#[tokio::test]
async fn fbpool_persist_and_register() {
    let dir = TempDir::new().unwrap();
    let store = RedbStore::new(RawCodec, dir.path().join("temp.redb"));
    let backing = Arc::new(BackingStore::new(store, tokio::runtime::Handle::current()));
    let pool: Arc<FBPool<Vec<u8>, RedbStore<RawCodec>>> = Arc::new(FBPool::new(backing.clone(), 10));

    let persist_path = RedbPath::new(dir.path().join("persist.redb"));
    let tracked = backing.blocking_track_path(persist_path);
    let tracked = Arc::new(tracked);

    // Insert and persist
    let fb = pool.insert(vec![42u8, 43, 44]);
    fb.spawn_persist(&tracked).await.await.unwrap();

    // Verify it shows up in sanitized keys
    let keys = tracked.all_keys();
    assert_eq!(keys.len(), 1);

    // Register from persist into a new pool
    let key = fb.key();
    drop(fb);

    // Wait for cleanup
    tokio::time::sleep(Duration::from_millis(100)).await;

    let fb2 = pool.register(&tracked, key).await.unwrap();
    let guard = fb2.load().await;
    assert_eq!(&*guard, &vec![42u8, 43, 44]);
}
