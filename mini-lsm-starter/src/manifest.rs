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

use std::fs::OpenOptions;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::{fs::File, io::Write};

use anyhow::{Result, bail};
use bytes::{Buf, BufMut};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

use crate::compact::CompactionTask;

const MANIFEST_FILE: &str = "MANIFEST";
const U32_SIZE: usize = std::mem::size_of::<u32>();

pub struct Manifest {
    file: Arc<Mutex<File>>,
}

#[derive(Serialize, Deserialize)]
pub enum ManifestRecord {
    /// SST id, and the largest commit timestamp among the versions it holds.
    Flush(usize, u64),
    NewMemtable(usize),
    Compaction(CompactionTask, Vec<usize>),
}

impl Manifest {
    /// Create a new, empty manifest. Fails if one already exists.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(path.as_ref().join(MANIFEST_FILE))?;
        Ok(Manifest {
            file: Arc::new(Mutex::new(file)),
        })
    }

    /// Open an existing manifest and read back its records. Fails if there is no manifest, or if
    /// any record is incomplete, fails its checksum, or does not parse. Nothing is repaired.
    ///
    /// Record layout: `| len: u32 | JSON record | checksum: u32 |`, big-endian. The checksum
    /// covers the JSON bytes.
    pub fn recover(path: impl AsRef<Path>) -> Result<(Self, Vec<ManifestRecord>)> {
        let mut manifest_bytes: Vec<u8> = Vec::new();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .open(path.as_ref().join(MANIFEST_FILE))?;
        file.read_to_end(&mut manifest_bytes)?;
        let mut remaining = manifest_bytes.as_slice();
        let mut manifest_records = Vec::new();
        while remaining.has_remaining() {
            let index = manifest_records.len();
            if remaining.remaining() < U32_SIZE {
                bail!("manifest record {index}: truncated length header");
            }
            let len = remaining.get_u32() as usize;
            if remaining.remaining() < len + U32_SIZE {
                bail!(
                    "manifest record {index}: needs {} bytes after the length header, {} left",
                    len + U32_SIZE,
                    remaining.remaining()
                );
            }
            let (json, rest) = remaining.split_at(len);
            remaining = rest;
            let stored = remaining.get_u32();
            let computed = crc32fast::hash(json);
            if stored != computed {
                bail!(
                    "manifest record {index}: checksum mismatch (stored {stored:#010x}, computed {computed:#010x})"
                );
            }
            manifest_records.push(serde_json::from_slice::<ManifestRecord>(json)?);
        }

        Ok((
            Manifest {
                file: Arc::new(Mutex::new(file)),
            },
            manifest_records,
        ))
    }

    pub fn create_or_recover(path: impl AsRef<Path>) -> Result<(Self, Vec<ManifestRecord>)> {
        if path.as_ref().join(MANIFEST_FILE).try_exists()? {
            Self::recover(path)
        } else {
            Ok((Self::create(path)?, Vec::new()))
        }
    }

    pub fn add_record(
        &self,
        _state_lock_observer: &MutexGuard<()>,
        record: ManifestRecord,
    ) -> Result<()> {
        self.add_record_when_init(record)
    }

    pub fn add_record_when_init(&self, record: ManifestRecord) -> Result<()> {
        let json = serde_json::to_vec(&record)?;
        let mut bytes = Vec::with_capacity(U32_SIZE + json.len() + U32_SIZE);
        bytes.put_u32(u32::try_from(json.len())?);
        bytes.extend_from_slice(&json);
        bytes.put_u32(crc32fast::hash(&json));
        let mut file = self.file.lock();
        file.write_all(&bytes)?;
        file.sync_all()?; // fsync: flush bytes to disk before returning
        Ok(())
    }
}
