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

use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use bytes::BufMut;

use super::{BlockMeta, SsTable};
use crate::{
    block::BlockBuilder,
    key::{KeySlice, KeyVec},
    lsm_storage::BlockCache,
    table::{FileObject, bloom::Bloom},
};
use farmhash::fingerprint32;

struct BloomInputs {
    key_hashes: Vec<u32>,
    false_positive_rate: f64,
}
/// Builds an SSTable from key-value pairs.
pub struct SsTableBuilder {
    builder: BlockBuilder,
    first_key: KeyVec,
    last_key: KeyVec,
    data: Vec<u8>,
    pub(crate) meta: Vec<BlockMeta>,
    block_size: usize,
    bloom_inputs: BloomInputs,
    max_ts: u64,
}

impl SsTableBuilder {
    /// Create a builder based on target block size.
    pub fn new(block_size: usize) -> Self {
        SsTableBuilder {
            builder: BlockBuilder::new(block_size),
            first_key: KeyVec::new(),
            last_key: KeyVec::new(),
            data: Vec::new(),
            meta: Vec::new(),
            block_size,
            bloom_inputs: BloomInputs {
                key_hashes: Vec::new(),
                false_positive_rate: 0.01,
            },
            max_ts: 0,
        }
    }

    /// Adds a key-value pair to SSTable.
    ///
    /// Note: You should split a new block when the current block is full.(`std::mem::replace` may
    /// be helpful here)
    pub fn add(&mut self, key: KeySlice, value: &[u8]) {
        if !self.builder.add(key, value) {
            self.write_block_to_data();
            assert!(
                self.builder.add(key, value),
                "An empty block builder must accept the first entry"
            );
        }
        if self.first_key.is_empty() {
            self.first_key = key.to_key_vec();
        }
        self.last_key = key.to_key_vec();
        self.max_ts = self.max_ts.max(key.ts());
        self.bloom_inputs
            .key_hashes
            .push(fingerprint32(key.key_ref()));
    }

    fn write_block_to_data(&mut self) {
        let old = std::mem::replace(&mut self.builder, BlockBuilder::new(self.block_size));
        self.meta.push(BlockMeta {
            offset: self.data.len(),
            first_key: std::mem::take(&mut self.first_key).into_key_bytes(),
            last_key: std::mem::take(&mut self.last_key).into_key_bytes(),
        });
        let encoded = old.build().encode();
        self.data.extend_from_slice(&encoded);
        self.data.put_u32(crc32fast::hash(&encoded));
    }

    /// Get the estimated size of the SSTable.
    ///
    /// Since the data blocks contain much more data than meta blocks, just return the size of data
    /// blocks here. Block checksums are not counted, so the size reflects block content only.
    pub fn estimated_size(&self) -> usize {
        self.data.len() - self.meta.len() * std::mem::size_of::<u32>()
    }

    /// Whether nothing has been added, counting the block still being built.
    pub fn is_empty(&self) -> bool {
        self.meta.is_empty() && self.builder.is_empty()
    }

    /// Builds the SSTable and writes it to the given path. Use the `FileObject` structure to manipulate the disk objects.
    pub fn build(
        #[allow(unused_mut)] mut self,
        id: usize,
        block_cache: Option<Arc<BlockCache>>,
        path: impl AsRef<Path>,
    ) -> Result<SsTable> {
        if !self.builder.is_empty() {
            self.write_block_to_data(); // flush the final partial block
        }
        let meta_offset = self.data.len();
        let mut buf = self.data;
        BlockMeta::encode_block_meta(self.meta.as_slice(), &mut buf);
        buf.put_u32(meta_offset as u32);
        buf.put_u64(self.max_ts);

        let bloom = Bloom::build_from_key_hashes(
            &self.bloom_inputs.key_hashes,
            Bloom::bloom_bits_per_key(
                self.bloom_inputs.key_hashes.len(),
                self.bloom_inputs.false_positive_rate,
            ),
        );
        let bloom_offset = buf.len();
        bloom.encode(&mut buf);
        buf.put_u32(bloom_offset as u32);

        let file = FileObject::create(path.as_ref(), buf)?;
        SsTable::open(id, block_cache, file)
    }

    #[cfg(test)]
    pub(crate) fn build_for_test(self, path: impl AsRef<Path>) -> Result<SsTable> {
        self.build(0, None, path)
    }
}
