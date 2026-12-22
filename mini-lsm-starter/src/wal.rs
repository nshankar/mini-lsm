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

use ::std::fs::OpenOptions;
use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, BufMut, Bytes};
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use std::fs::File;
use std::io::BufWriter;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;

use crate::key::{KeyBytes, KeySlice};

const U32_SIZE: usize = std::mem::size_of::<u32>();

pub struct Wal {
    file: Arc<Mutex<BufWriter<File>>>,
}

impl Wal {
    /// Week 2 Day 6: create a new write-ahead log.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path)?;
        Ok(Wal {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    /// Week 2 Day 6: recover entries from a write-ahead log.
    pub fn recover(path: impl AsRef<Path>, skiplist: &SkipMap<KeyBytes, Bytes>) -> Result<Self> {
        let path = path.as_ref();
        let mut wal_bytes: Vec<u8> = Vec::new();
        // `NewMemtable` is appended before the WAL file is created, so a crash in between leaves
        // a live memtable with no file. It never accepted writes, so recover it as empty.
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        file.read_to_end(&mut wal_bytes)?;

        let mut offset = 0;
        while offset < wal_bytes.len() {
            let frame = &wal_bytes[offset..];
            let Some(frame_len) = Self::complete_frame_len(frame) else {
                eprintln!(
                    "wal {}: discarding incomplete final frame at byte {offset} ({} bytes)",
                    path.display(),
                    frame.len()
                );
                file.set_len(offset as u64)?;
                file.sync_all()?;
                break;
            };
            let records = Self::decode_frame(&frame[..frame_len])
                .with_context(|| format!("wal {}: frame at byte {offset}", path.display()))?;
            for (key, value) in records {
                skiplist.insert(key, value);
            }
            offset += frame_len;
        }

        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    /// Week 2 Day 6: append a key-value pair to the write-ahead log.
    pub fn put(&self, key: KeySlice, value: &[u8]) -> Result<()> {
        self.put_batch(&[(key, value)])
    }

    /// Week 3 Day 5: append a batch of key-value pairs as one frame.
    pub fn put_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        let frame = Self::encode_frame(data)?;
        // needs `sync` to be durable.
        self.file.lock().write_all(&frame)?;
        Ok(())
    }

    /// Week 2 Day 6: synchronize the write-ahead log to storage.
    pub fn sync(&self) -> Result<()> {
        let mut file = self.file.lock();
        file.flush()?; // BufWriter -> kernel
        file.get_ref().sync_all()?; // kernel -> disk
        Ok(())
    }

    /// Encode `data` as one frame; `decode_frame` is the inverse. Layout, big-endian:
    /// `| batch_size: u32 | (key_len: u16 | key | ts: u64 | value_len: u16 | value)* | checksum: u32 |`.
    /// `batch_size` is the body's byte length, `key_len` excludes the timestamp, and the checksum
    /// covers the body. Fails rather than truncate a length that does not fit its field.
    fn encode_frame(data: &[(KeySlice, &[u8])]) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        for (key, value) in data {
            let key_len = u16::try_from(key.key_len())
                .with_context(|| format!("key of {} bytes does not fit in u16", key.key_len()))?;
            let value_len = u16::try_from(value.len())
                .with_context(|| format!("value of {} bytes does not fit in u16", value.len()))?;
            body.put_u16(key_len);
            body.put_slice(key.key_ref());
            body.put_u64(key.ts());
            body.put_u16(value_len);
            body.put_slice(value);
        }
        let batch_size = u32::try_from(body.len())
            .with_context(|| format!("batch of {} bytes does not fit in u32", body.len()))?;

        let mut frame = Vec::with_capacity(U32_SIZE + body.len() + U32_SIZE);
        frame.put_u32(batch_size);
        frame.put_slice(&body);
        frame.put_u32(crc32fast::hash(&body));
        Ok(frame)
    }

    /// Decode one complete frame from `encode_frame`: check its checksum, then parse every record
    /// in its body.
    fn decode_frame(mut frame: &[u8]) -> Result<Vec<(KeyBytes, Bytes)>> {
        let batch_size = frame.get_u32() as usize;
        let (body, mut footer) = frame.split_at(batch_size);
        let stored = footer.get_u32();
        let computed = crc32fast::hash(body);
        if stored != computed {
            bail!("checksum mismatch (stored {stored:#010x}, computed {computed:#010x})");
        }

        let mut body = body;
        let mut records = Vec::new();
        while !body.is_empty() {
            let key_len = Self::take(&mut body, 2, "key length")?.get_u16() as usize;
            let key = Self::take(&mut body, key_len, "key")?;
            let ts = Self::take(&mut body, 8, "timestamp")?.get_u64();
            let value_len = Self::take(&mut body, 2, "value length")?.get_u16() as usize;
            let value = Self::take(&mut body, value_len, "value")?;
            records.push((
                KeyBytes::from_bytes_with_ts(Bytes::copy_from_slice(key), ts),
                Bytes::copy_from_slice(value),
            ));
        }
        Ok(records)
    }

    /// The length of the frame at the start of `bytes`, or `None` if `bytes` ends inside it.
    fn complete_frame_len(bytes: &[u8]) -> Option<usize> {
        let header = bytes.get(..U32_SIZE)?;
        let batch_size = u32::from_be_bytes(header.try_into().ok()?) as usize;
        let frame_len = U32_SIZE + batch_size + U32_SIZE;
        (bytes.len() >= frame_len).then_some(frame_len)
    }

    /// Split `len` bytes off the front of `body`, failing if `field` would run past its end.
    fn take<'a>(body: &mut &'a [u8], len: usize, field: &str) -> Result<&'a [u8]> {
        let (head, rest) = body.split_at_checked(len).ok_or_else(|| {
            anyhow!(
                "{field} needs {len} bytes, only {} left in the batch",
                body.len()
            )
        })?;
        *body = rest;
        Ok(head)
    }
}
