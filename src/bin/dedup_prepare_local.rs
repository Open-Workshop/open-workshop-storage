//! Experimental local-only helper; protocol and on-disk format are not stable.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, Write},
    path::PathBuf,
};

use open_workshop_storage::loader::dedup::experimental::{
    prepare_file, ChunkId, ChunkParams, ChunkSink,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Request {
    name: String,
    source: PathBuf,
}

#[derive(Serialize)]
struct Response {
    manifest: Option<open_workshop_storage::loader::dedup::experimental::FileManifest>,
    error: Option<String>,
}

struct StagingSink {
    root: PathBuf,
}

impl ChunkSink for StagingSink {
    fn contains(&mut self, id: ChunkId) -> io::Result<bool> {
        self.root.join(chunk_name(id)).try_exists()
    }

    fn put(&mut self, id: ChunkId, _plain_size: u32, frame: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.root.join(chunk_name(id)))?;
        file.write_all(frame)
    }
}

fn chunk_name(id: ChunkId) -> String {
    id.0.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let root = args
        .next()
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("usage: dedup_prepare_local STAGING_DIRECTORY [1|2|3]"))?;
    let compression_level: i32 = match args.next() {
        Some(value) => value
            .into_string()
            .map_err(|_| anyhow::anyhow!("compression level must be UTF-8"))?
            .parse()?,
        None => 1,
    };
    if !matches!(compression_level, 1..=3) || args.next().is_some() {
        anyhow::bail!("experimental compression level must be 1, 2, or 3");
    }
    fs::create_dir_all(&root)?;
    let mut sink = StagingSink { root };
    let params = ChunkParams {
        min: 32 * 1024,
        average: 128 * 1024,
        max: 512 * 1024,
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut output = stdout.lock();
    for line in stdin.lock().lines() {
        let result = (|| -> anyhow::Result<_> {
            let req: Request = serde_json::from_str(&line?)?;
            let input = File::open(req.source)?;
            Ok(prepare_file(
                req.name,
                input,
                params,
                compression_level,
                &mut sink,
            )?)
        })();
        let response = match result {
            Ok(manifest) => Response {
                manifest: Some(manifest),
                error: None,
            },
            Err(error) => Response {
                manifest: None,
                error: Some(format!("{error:#}")),
            },
        };
        serde_json::to_writer(&mut output, &response)?;
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}
