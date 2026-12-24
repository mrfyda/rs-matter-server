//! Where rs-matter keeps its own state: the fabric, above all.

use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use rs_matter::error::{Error, ErrorCode};
use rs_matter::persist::KvBlobStore;

use super::private::write_private;

/// One file per key, named as rs-matter's `DirKvBlobStore` names them.
///
/// That store truncates a file before rewriting it, so a write that fails
/// loses the fabric, and it logs every value, private keys included, at debug.
pub struct PrivateBlobStore {
    dir: PathBuf,
}

impl PrivateBlobStore {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    fn path(&self, key: u16) -> PathBuf {
        self.dir.join(format!("k_{key:04x}"))
    }
}

impl KvBlobStore for PrivateBlobStore {
    fn load<'a>(&mut self, key: u16, buf: &'a mut [u8]) -> Result<Option<&'a [u8]>, Error> {
        let data = match fs::read(self.path(key)) {
            Ok(data) => data,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let stored = buf.get_mut(..data.len()).ok_or(ErrorCode::BufferTooSmall)?;
        stored.copy_from_slice(&data);
        Ok(Some(stored))
    }

    fn store(&mut self, key: u16, data: &[u8], _buf: &mut [u8]) -> Result<(), Error> {
        Ok(write_private(&self.path(key), data)?)
    }

    fn remove(&mut self, key: u16, _buf: &mut [u8]) -> Result<(), Error> {
        match fs::remove_file(self.path(key)) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(store: &mut PrivateBlobStore, key: u16, room: usize) -> Result<Option<Vec<u8>>, Error> {
        let mut buf = vec![0; room];
        Ok(store.load(key, &mut buf)?.map(<[u8]>::to_vec))
    }

    #[test]
    fn a_blob_reads_back_until_it_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = PrivateBlobStore::new(dir.path());
        assert_eq!(load(&mut store, 1, 8).unwrap(), None);

        store.store(1, b"fabric", &mut []).unwrap();
        assert_eq!(load(&mut store, 1, 8).unwrap().unwrap(), b"fabric");
        assert_eq!(load(&mut store, 1, 6).unwrap().unwrap(), b"fabric");
        assert!(load(&mut store, 1, 5).is_err(), "never a truncated value");

        store.remove(1, &mut []).unwrap();
        store.remove(1, &mut []).unwrap();
        assert_eq!(load(&mut store, 1, 8).unwrap(), None);
    }

    /// Installs in the field were written by rs-matter's own store.
    #[test]
    fn what_rs_matters_own_store_wrote_is_found() {
        let dir = tempfile::tempdir().unwrap();
        rs_matter::persist::DirKvBlobStore::new(dir.path().to_path_buf())
            .store(0x1f, b"fabric")
            .unwrap();
        let mut store = PrivateBlobStore::new(dir.path());
        assert_eq!(load(&mut store, 0x1f, 8).unwrap().unwrap(), b"fabric");
    }
}
