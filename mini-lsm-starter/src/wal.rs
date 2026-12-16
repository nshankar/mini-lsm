// REMOVE THIS LINE after fully implementing this functionality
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

use ::std::fs::OpenOptions;
use anyhow::Result;
use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use parking_lot::Mutex;
use std::fs::File;
use std::io::BufWriter;
use std::io::{Cursor, Read, Write};
use std::path::Path;
use std::sync::Arc;

use crate::key::{KeyBytes, KeySlice};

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
        let mut wal_bytes: Vec<u8> = Vec::new();
        // `NewMemtable` is appended before the WAL file is created, so a crash in between leaves
        // a live memtable with no file. It never accepted writes, so recover it as empty.
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        file.read_to_end(&mut wal_bytes)?;

        // Replay records until one fails to read.
        let mut cursor = Cursor::new(wal_bytes.as_slice());
        while let Ok((key, value)) = Self::parse_record(&mut cursor) {
            skiplist.insert(key, value);
        }

        Ok(Self {
            file: Arc::new(Mutex::new(BufWriter::new(file))),
        })
    }

    /// Week 2 Day 6: append a key-value pair to the write-ahead log.
    pub fn put(&self, key: KeySlice, value: &[u8]) -> Result<()> {
        // Record layout: | key_len: u16 | key | ts: u64 | value_len: u16 | value | checksum: u32 |,
        // big-endian. `key_len` excludes the timestamp.
        let mut record = Vec::with_capacity(2 + key.raw_len() + 2 + value.len() + 4);
        record.extend_from_slice(&u16::try_from(key.key_len())?.to_be_bytes());
        record.extend_from_slice(key.key_ref());
        record.extend_from_slice(&key.ts().to_be_bytes());
        record.extend_from_slice(&u16::try_from(value.len())?.to_be_bytes());
        record.extend_from_slice(value);
        record.extend_from_slice(&crc32fast::hash(&record).to_be_bytes());
        // needs `sync` to be durable.
        self.file.lock().write_all(&record)?;
        Ok(())
    }

    /// Week 3 Day 5: append a batch of key-value pairs.
    pub fn put_batch(&self, data: &[(KeySlice, &[u8])]) -> Result<()> {
        unimplemented!()
    }

    /// Week 2 Day 6: synchronize the write-ahead log to storage.
    pub fn sync(&self) -> Result<()> {
        let mut file = self.file.lock();
        file.flush()?; // BufWriter -> kernel
        file.get_ref().sync_all()?; // kernel -> disk
        Ok(())
    }

    /// Read one `| key_len (u16) | key | ts (u64) | value_len (u16) | value | checksum (u32) |`
    /// record, with big-endian integers. Fails if the reader ends before the record is complete or if the
    /// checksum does not match the bytes before it.
    fn parse_record(reader: &mut impl Read) -> std::io::Result<(KeyBytes, Bytes)> {
        let mut hasher = crc32fast::Hasher::new();

        let mut len = [0u8; 2];
        reader.read_exact(&mut len)?;
        hasher.update(&len);
        let mut key = vec![0; u16::from_be_bytes(len) as usize];
        reader.read_exact(&mut key)?;
        hasher.update(&key);

        let mut ts = [0u8; 8];
        reader.read_exact(&mut ts)?;
        hasher.update(&ts);

        reader.read_exact(&mut len)?;
        hasher.update(&len);
        let mut value = vec![0; u16::from_be_bytes(len) as usize];
        reader.read_exact(&mut value)?;
        hasher.update(&value);

        let mut stored = [0u8; 4];
        reader.read_exact(&mut stored)?;
        let stored = u32::from_be_bytes(stored);
        let computed = hasher.finalize();
        if stored != computed {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "wal record checksum mismatch (stored {stored:#010x}, computed {computed:#010x})"
                ),
            ));
        }
        Ok((
            KeyBytes::from_bytes_with_ts(key.into(), u64::from_be_bytes(ts)),
            value.into(),
        ))
    }
}
