//! Tiny fixture writer for classic ZIP. Raw records enable malformed input tests.
use std::io::Write;
pub fn zip_files(files: &[(&str, &[u8])]) -> Vec<u8> {
    entries(
        &files
            .iter()
            .map(|&(n, b)| (n, b, if n.ends_with('/') { 0o040755 } else { 0o100644 }))
            .collect::<Vec<_>>(),
        true,
    )
}

pub fn entries(files: &[(&str, &[u8], u32)], deflate: bool) -> Vec<u8> {
    let mut result = Vec::new();
    let mut index = Vec::new();
    for &(name, data, mode) in files {
        let offset = result.len() as u32;
        let mut common = Vec::new();
        let compressed = deflate && !name.ends_with('/');
        let body = if compressed {
            let mut writer =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
            writer.write_all(data).unwrap();
            writer.finish().unwrap()
        } else {
            data.to_vec()
        };
        for word in [20u16, 0, if compressed { 8 } else { 0 }, 0, 0x5021] {
            common.extend(word.to_le_bytes());
        }
        for word in [crc32fast::hash(data), body.len() as u32, data.len() as u32] {
            common.extend(word.to_le_bytes());
        }
        common.extend((name.len() as u16).to_le_bytes());
        common.extend([0; 2]);
        result.extend(b"PK\x03\x04");
        result.extend(&common);
        result.extend(name.as_bytes());
        result.extend(body);
        index.extend(b"PK\x01\x02\x14\x03");
        index.extend(&common);
        index.extend([0; 6]);
        index.extend((mode << 16).to_le_bytes());
        index.extend(offset.to_le_bytes());
        index.extend(name.as_bytes());
    }
    let start = result.len() as u32;
    result.extend(&index);
    result.extend(b"PK\x05\x06\0\0\0\0");
    for _ in 0..2 {
        result.extend((files.len() as u16).to_le_bytes());
    }
    result.extend((index.len() as u32).to_le_bytes());
    result.extend(start.to_le_bytes());
    result.extend([0; 2]);
    result
}
