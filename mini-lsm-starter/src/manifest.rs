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

use anyhow::Result;
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};

use crate::compact::CompactionTask;

const MANIFEST_FILE: &str = "MANIFEST";

pub struct Manifest {
    file: Arc<Mutex<File>>,
}

#[derive(Serialize, Deserialize)]
pub enum ManifestRecord {
    Flush(usize),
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

    /// Open an existing manifest and read back its records. Fails if there is no manifest or a
    /// record does not parse.
    pub fn recover(path: impl AsRef<Path>) -> Result<(Self, Vec<ManifestRecord>)> {
        let mut manifest_bytes: Vec<u8> = Vec::new();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .open(path.as_ref().join(MANIFEST_FILE))?;
        file.read_to_end(&mut manifest_bytes)?;
        let stream = serde_json::Deserializer::from_slice(manifest_bytes.as_slice())
            .into_iter::<ManifestRecord>();
        let manifest_records = stream.collect::<Result<Vec<_>, _>>()?;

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
        let mut bytes = serde_json::to_vec(&record)?;
        bytes.push(b'\n');
        let mut file = self.file.lock();
        file.write_all(&bytes)?;
        file.sync_all()?; // fsync: flush bytes to disk before returning
        Ok(())
    }
}
