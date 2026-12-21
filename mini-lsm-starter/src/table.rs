// Copyright (c) 2022-2026 Alex Chi Z
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(unused_variables)] // TODO(you): remove this lint after implementing this mod
#![allow(dead_code)] // TODO(you): remove this lint after implementing this mod

pub(crate) mod bloom;
mod builder;
mod iterator;

use std::fs::File;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Result, bail};
pub use builder::SsTableBuilder;
use bytes::{Buf, BufMut};
pub use iterator::SsTableIterator;

use crate::block::Block;
use crate::key::{KeyBytes, KeySlice};
use crate::lsm_storage::BlockCache;

use self::bloom::Bloom;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockMeta {
    /// Offset of this data block.
    pub offset: usize,
    /// The first key of the data block.
    pub first_key: KeyBytes,
    /// The last key of the data block.
    pub last_key: KeyBytes,
}

impl BlockMeta {
    /// Encode block meta to a buffer.
    /// You may add extra fields to the buffer,
    /// in order to help keep track of `first_key` when decoding from the same buffer in the future.
    pub fn encode_block_meta(
        block_meta: &[BlockMeta],
        #[allow(clippy::ptr_arg)] // remove this allow after you finish
        buf: &mut Vec<u8>,
    ) {
        let start = buf.len();
        buf.put_u32(block_meta.len() as u32);
        for meta in block_meta {
            buf.put_u32(meta.offset as u32);
            buf.put_u32(meta.first_key.key_len() as u32);
            buf.put_slice(meta.first_key.key_ref());
            buf.put_u64(meta.first_key.ts());
            buf.put_u32(meta.last_key.key_len() as u32);
            buf.put_slice(meta.last_key.key_ref());
            buf.put_u64(meta.last_key.ts());
        }
        let checksum = crc32fast::hash(&buf[start..]);
        buf.put_u32(checksum);
    }

    /// Decode block meta from a buffer, verifying its checksum before parsing any entry.
    pub fn decode_block_meta(buf: &[u8]) -> Result<Vec<BlockMeta>> {
        const U32_SIZE: usize = std::mem::size_of::<u32>();
        let Some(content_len) = buf.len().checked_sub(U32_SIZE) else {
            bail!(
                "block meta is {} bytes, too small to hold a checksum",
                buf.len()
            );
        };
        let (content, mut checksum_bytes) = buf.split_at(content_len);
        let stored = checksum_bytes.get_u32();
        let computed = crc32fast::hash(content);
        if stored != computed {
            bail!(
                "block meta checksum mismatch (stored {stored:#010x}, computed {computed:#010x})"
            );
        }

        let mut buf = content;
        let read_u32 = |buf: &mut &[u8]| -> Result<usize> {
            if buf.remaining() < U32_SIZE {
                bail!("block meta truncated: expected a u32");
            }
            Ok(buf.get_u32() as usize)
        };
        let read_key = |buf: &mut &[u8]| -> Result<KeyBytes> {
            const U64_SIZE: usize = std::mem::size_of::<u64>();
            let len = read_u32(buf)?;
            if buf.remaining() < len + U64_SIZE {
                bail!(
                    "block meta truncated: key of {len} bytes plus timestamp, {} left",
                    buf.remaining()
                );
            }
            let key = buf.copy_to_bytes(len);
            let ts = buf.get_u64();
            Ok(KeyBytes::from_bytes_with_ts(key, ts))
        };

        let count = read_u32(&mut buf)?;
        let mut block_metas = Vec::new();
        for _ in 0..count {
            let offset = read_u32(&mut buf)?;
            let first_key = read_key(&mut buf)?;
            let last_key = read_key(&mut buf)?;
            block_metas.push(BlockMeta {
                offset,
                first_key,
                last_key,
            });
        }
        if buf.has_remaining() {
            bail!(
                "block meta has {} trailing bytes after {count} entries",
                buf.remaining()
            );
        }
        Ok(block_metas)
    }
}

/// A file object.
pub struct FileObject(Option<File>, u64);

impl FileObject {
    pub fn read(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let mut data = vec![0; len as usize];
        self.0
            .as_ref()
            .unwrap()
            .read_exact_at(&mut data[..], offset)?;
        Ok(data)
    }

    pub fn size(&self) -> u64 {
        self.1
    }

    /// Create a new file object (day 2) and write the file to the disk (day 4).
    pub fn create(path: &Path, data: Vec<u8>) -> Result<Self> {
        std::fs::write(path, &data)?;
        File::open(path)?.sync_all()?;
        Ok(FileObject(
            Some(File::options().read(true).write(false).open(path)?),
            data.len() as u64,
        ))
    }

    pub fn open(path: &Path) -> Result<Self> {
        let file = File::options().read(true).write(false).open(path)?;
        let size = file.metadata()?.len();
        Ok(FileObject(Some(file), size))
    }
}

/// An SSTable.
pub struct SsTable {
    /// The actual storage unit of SsTable, the format is as above.
    pub(crate) file: FileObject,
    /// The meta blocks that hold info for data blocks.
    pub(crate) block_meta: Vec<BlockMeta>,
    /// The offset that indicates the start point of meta blocks in `file`.
    pub(crate) block_meta_offset: usize,
    id: usize,
    block_cache: Option<Arc<BlockCache>>,
    first_key: KeyBytes,
    last_key: KeyBytes,
    pub(crate) bloom: Option<Bloom>,
    /// The maximum timestamp stored in this SST, implemented in week 3.
    max_ts: u64,
}

impl SsTable {
    #[cfg(test)]
    pub(crate) fn open_for_test(file: FileObject) -> Result<Self> {
        Self::open(0, None, file)
    }

    /// Open SSTable from a file.
    pub fn open(id: usize, block_cache: Option<Arc<BlockCache>>, file: FileObject) -> Result<Self> {
        const U32_SIZE: u64 = std::mem::size_of::<u32>() as u64;
        const U64_SIZE: u64 = std::mem::size_of::<u64>() as u64;

        let size = file.size();
        // Layout: [blocks][block meta + crc][meta offset: u32][max_ts: u64][bloom + crc][bloom offset: u32]
        if size < U32_SIZE + U64_SIZE + U32_SIZE {
            bail!(
                "sst {id}: file is {size} bytes, too small to hold the meta, max_ts, and bloom offsets"
            );
        }
        let read_u32 = |offset: u64| -> Result<u64> {
            let bytes: [u8; 4] = file
                .read(offset, U32_SIZE)?
                .try_into()
                .expect("read returns exactly the requested length");
            Ok(u32::from_be_bytes(bytes) as u64)
        };
        let read_u64 = |offset: u64| -> Result<u64> {
            let bytes: [u8; 8] = file
                .read(offset, U64_SIZE)?
                .try_into()
                .expect("read returns exactly the requested length");
            Ok(u64::from_be_bytes(bytes))
        };

        let bloom_offset = read_u32(size - U32_SIZE)?;
        if bloom_offset < U32_SIZE || bloom_offset > size - U32_SIZE {
            bail!("sst {id}: bloom offset {bloom_offset} out of range for file of {size} bytes");
        }
        let bloom = Bloom::decode(&file.read(bloom_offset, size - U32_SIZE - bloom_offset)?)?;

        let max_ts_offset = bloom_offset - U64_SIZE;
        let max_ts = read_u64(max_ts_offset)?;

        let meta_offset_offset = max_ts_offset - U32_SIZE;
        let block_meta_offset = read_u32(meta_offset_offset)?;
        if block_meta_offset > meta_offset_offset {
            bail!(
                "sst {id}: meta offset {block_meta_offset} out of range (meta ends at {meta_offset_offset})"
            );
        }
        let block_meta = BlockMeta::decode_block_meta(
            file.read(block_meta_offset, meta_offset_offset - block_meta_offset)?
                .as_slice(),
        )?;
        let block_meta_offset = block_meta_offset as usize;

        let (Some(first), Some(last)) = (block_meta.first(), block_meta.last()) else {
            bail!("sst {id}: meta section is empty, SST has no blocks");
        };
        let first_key = first.first_key.clone();
        let last_key = last.last_key.clone();

        Ok(Self {
            file,
            block_meta,
            block_meta_offset,
            id,
            block_cache,
            first_key,
            last_key,
            bloom: Some(bloom),
            max_ts,
        })
    }

    /// Create a mock SST with only first key + last key metadata
    pub fn create_meta_only(
        id: usize,
        file_size: u64,
        first_key: KeyBytes,
        last_key: KeyBytes,
    ) -> Self {
        Self {
            file: FileObject(None, file_size),
            block_meta: vec![],
            block_meta_offset: 0,
            id,
            block_cache: None,
            first_key,
            last_key,
            bloom: None,
            max_ts: 0,
        }
    }

    /// Read a block from the disk.
    pub fn read_block(&self, block_idx: usize) -> Result<Arc<Block>> {
        let block_start = self.block_meta[block_idx].offset as u64;
        let block_end = match self.block_meta.get(block_idx + 1) {
            Some(meta) => meta.offset as u64,
            None => self.block_meta_offset as u64,
        };

        let raw_bytes = self.file.read(block_start, block_end - block_start)?;
        let Some(content_len) = raw_bytes.len().checked_sub(std::mem::size_of::<u32>()) else {
            bail!(
                "sst {}: block {block_idx} is {} bytes, too small to hold a checksum",
                self.id,
                raw_bytes.len()
            );
        };
        let (content, mut checksum_bytes) = raw_bytes.split_at(content_len);
        let stored = checksum_bytes.get_u32();
        let computed = crc32fast::hash(content);
        if stored != computed {
            bail!(
                "sst {}: block {block_idx} checksum mismatch (stored {stored:#010x}, computed {computed:#010x})",
                self.id
            );
        }
        Ok(Arc::new(Block::decode(content)))
    }

    /// Read a block from disk, with block cache. (Day 4)
    pub fn read_block_cached(&self, block_idx: usize) -> Result<Arc<Block>> {
        match &self.block_cache {
            Some(c) => c
                .try_get_with((self.id, block_idx), || self.read_block(block_idx))
                .map_err(|e| anyhow::anyhow!("{e:#}")),
            None => self.read_block(block_idx),
        }
    }

    /// Find the block that may contain `key`.
    /// Note: You may want to make use of the `first_key` stored in `BlockMeta`.
    /// You may also assume the key-value pairs stored in each consecutive block are sorted.
    pub fn find_block_idx(&self, key: KeySlice) -> usize {
        self.block_meta
            .partition_point(|m| m.last_key.as_key_slice() < key)
    }

    /// Get number of data blocks.
    pub fn num_of_blocks(&self) -> usize {
        self.block_meta.len()
    }

    pub fn first_key(&self) -> &KeyBytes {
        &self.first_key
    }

    pub fn last_key(&self) -> &KeyBytes {
        &self.last_key
    }

    pub fn range_overlap(&self, lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
        let ends_after_lower = match lower {
            Bound::Included(l) => self.last_key.key_ref() >= l,
            Bound::Excluded(l) => self.last_key.key_ref() > l,
            Bound::Unbounded => true,
        };
        let starts_before_upper = match upper {
            Bound::Included(u) => self.first_key.key_ref() <= u,
            Bound::Excluded(u) => self.first_key.key_ref() < u,
            Bound::Unbounded => true,
        };
        ends_after_lower && starts_before_upper
    }

    pub fn table_size(&self) -> u64 {
        self.file.1
    }

    pub fn sst_id(&self) -> usize {
        self.id
    }

    pub fn max_ts(&self) -> u64 {
        self.max_ts
    }
}
