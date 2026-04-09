use std::io::{Read, Write};

/// Trait defining how to encode and decode a type `T` for storage.
///
/// Used by [`FBStore`](crate::fbstore::FBStore) and [`RedbStore`](crate::redb_store::RedbStore)
/// to handle serialization. Accepts `dyn Write`/`dyn Read` so implementations work with both
/// file handles and in-memory buffers.
pub trait Codec<T>: Send + Sync + 'static {
    /// Encodes the `data` and writes it to the provided writer.
    fn encode(&self, data: &T, writer: &mut dyn Write) -> anyhow::Result<()>;

    /// Reads from the reader and decodes it back into an instance of `T`.
    fn decode(&self, reader: &mut dyn Read) -> anyhow::Result<T>;
}
