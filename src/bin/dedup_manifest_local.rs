//! Local-only validator for compact database manifests.
use std::io::{self, BufRead, Write};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use open_workshop_storage::loader::dedup::experimental::decode_archive_manifest;

fn main() -> anyhow::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut output = stdout.lock();
    let validate_only = std::env::args().nth(1).as_deref() == Some("--validate");
    for line in stdin.lock().lines() {
        let result = (|| -> anyhow::Result<_> {
            let bytes = STANDARD.decode(line?)?;
            Ok(decode_archive_manifest(&bytes, 64 * 1024 * 1024)?)
        })();
        match result {
            Ok(_) if validate_only => output.write_all(b"ok")?,
            Ok(manifest) => serde_json::to_writer(&mut output, &manifest)?,
            Err(error) => serde_json::to_writer(
                &mut output,
                &serde_json::json!({ "error": format!("{error:#}") }),
            )?,
        }
        writeln!(output)?;
        output.flush()?;
    }
    Ok(())
}
