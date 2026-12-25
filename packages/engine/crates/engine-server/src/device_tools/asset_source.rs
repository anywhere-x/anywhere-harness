//! Locations declared by system asset loaders and their ZIP-to-Device transfer.
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    io::{Cursor, Read},
    sync::OnceLock,
};

use anywhere_engine_runtime::model_http::parse_http_endpoint;
use reqwest::{Client, Url};
use tokio::time::{Instant, timeout_at};

use super::{
    DeviceError,
    paths::{DeviceOs, FileLocator, Location, resolve_locator, split_locator},
    skill::{DIRECTORY_HEADER, MAX_ASSET_BYTES, PackedAsset},
};

#[derive(Clone)]
pub(super) enum AssetSource {
    Device(FileLocator),
    Http(Url),
}

impl AssetSource {
    pub(super) fn parse(uri: &str) -> Option<Self> {
        match split_locator(uri) {
            Location::Locator(file) => Some(Self::Device(file)),
            Location::Plain(_) if uri.len() <= 4096 => parse_http_endpoint(uri).map(Self::Http),
            Location::Plain(_) | Location::Invalid => None,
        }
    }
}

pub(super) fn device_path(file: &FileLocator, os: Option<&str>) -> Option<String> {
    match os {
        Some("windows") => resolve_locator(&file.raw_path, DeviceOs::Windows),
        Some("posix" | "linux" | "darwin") => resolve_locator(&file.raw_path, DeviceOs::Posix),
        // The canonical producer writes the Windows drive colon literally.
        // An encoded colon in the first segment can be a POSIX filename.
        _ if matches!(file.raw_path.as_bytes(), [letter, b':', b'/', ..] if letter.is_ascii_alphabetic())
            || file.raw_path.starts_with('/') =>
        {
            resolve_locator(&file.raw_path, DeviceOs::Windows)
                .or_else(|| resolve_locator(&file.raw_path, DeviceOs::Posix))
        }
        _ => resolve_locator(&file.raw_path, DeviceOs::Posix),
    }
}

pub(super) async fn fetch_archive<F: Future<Output = Result<(), DeviceError>>>(
    url: &Url,
    deadline: Instant,
    authorize: impl Fn() -> F,
) -> Result<PackedAsset, DeviceError> {
    static CLIENT: OnceLock<Result<Client, reqwest::Error>> = OnceLock::new();
    let unavailable = || DeviceError::before_send("DEVICE_UNREACHABLE");
    let client = CLIENT
        .get_or_init(|| {
            Client::builder()
                .retry(reqwest::retry::never())
                .referer(false)
                .redirect(reqwest::redirect::Policy::none())
                .build()
        })
        .as_ref()
        .map_err(|_| unavailable())?;
    static DOWNLOAD_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);
    let result = timeout_at(deadline, async {
        let slot = DOWNLOAD_SLOTS
            .acquire()
            .await
            .expect("download slots remain open");
        let mut current = url.clone();
        let mut redirects = 0;
        let mut response = loop {
            authorize().await?;
            let response = client
                .get(current.clone())
                .send()
                .await
                .map_err(|_| unavailable())?;
            if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                break response;
            }
            if redirects == 5 {
                return Err(unavailable());
            }
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(unavailable)?;
            let next = current
                .join(location)
                .ok()
                .and_then(|url| parse_http_endpoint(url.as_str()))
                .filter(|url| current.scheme() != "https" || url.scheme() == "https")
                .ok_or_else(unavailable)?;
            current = next;
            redirects += 1;
        };
        if !response.status().is_success() {
            return Err(unavailable());
        }
        if response
            .content_length()
            .is_some_and(|size| size > MAX_ASSET_BYTES as u64)
        {
            return Err(too_large());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            authorize().await?;
            if chunk.len() > MAX_ASSET_BYTES - bytes.len() {
                return Err(too_large());
            }
            bytes.extend_from_slice(&chunk);
        }
        authorize().await?;
        let packed = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            pack_zip(&bytes, deadline)
        })
        .await
        .map_err(|_| invalid_zip())??;
        authorize().await?;
        Ok(packed)
    })
    .await;
    result.unwrap_or_else(|_| Err(DeviceError::before_send("REQUEST_EXPIRED")))
}

const MAX_ENTRIES: usize = 8192;
const MAX_MEMBER_PATH: usize = 4096;

fn invalid_zip() -> DeviceError {
    DeviceError::before_send("INVALID_ARGUMENT")
}

fn too_large() -> DeviceError {
    DeviceError::before_send("RESOURCE_EXHAUSTED")
}

struct Member {
    index: usize,
    name: String,
    directory: bool,
    executable: u16,
}

fn pack_zip(bytes: &[u8], deadline: Instant) -> Result<PackedAsset, DeviceError> {
    let declared_members = member_count(bytes, deadline)?;
    let config = zip::read::Config {
        archive_offset: zip::read::ArchiveOffset::Known(0),
    };
    let mut zip =
        zip::ZipArchive::with_config(config, Cursor::new(bytes)).map_err(|_| invalid_zip())?;
    if zip.len() != declared_members {
        return Err(invalid_zip());
    }
    let mut members = Vec::with_capacity(zip.len());
    let mut names = BTreeMap::new();
    let mut roots = BTreeSet::new();
    let mut root_has_file = false;
    for index in 0..zip.len() {
        check_deadline(deadline)?;
        let file = zip.by_index(index).map_err(|_| invalid_zip())?;
        let directory = file.is_dir();
        let name = if directory {
            file.name().strip_suffix('/').ok_or_else(invalid_zip)?
        } else {
            file.name()
        };
        if name.len() > MAX_MEMBER_PATH
            || name.contains(['\\', ':'])
            || name.split('/').any(|segment| {
                matches!(segment, "" | "." | "..") || segment.chars().any(char::is_control)
            })
            || names.insert(name.to_owned(), directory).is_some()
            || file.is_symlink()
            || (directory && file.size() != 0)
        {
            return Err(invalid_zip());
        }
        let mode = file.unix_mode().unwrap_or_default();
        let kind = mode & 0o170000;
        if kind != 0 && kind != if directory { 0o040000 } else { 0o100000 } {
            return Err(invalid_zip());
        }
        let (first, remainder) = name.split_once('/').unwrap_or((name, ""));
        root_has_file |= remainder.is_empty() && !directory;
        roots.insert(first.to_owned());
        members.push(Member {
            index,
            name: name.into(),
            directory,
            executable: if directory { 0 } else { (mode & 0o111) as u16 },
        });
    }
    for name in names.keys() {
        check_deadline(deadline)?;
        let mut ancestor = name.as_str();
        while let Some((parent, _)) = ancestor.rsplit_once('/') {
            if names.get(parent) == Some(&false) {
                return Err(invalid_zip());
            }
            ancestor = parent;
        }
    }
    let wrapper = (!root_has_file && roots.len() == 1)
        .then(|| roots.first().map(String::as_str))
        .flatten();
    let mut output = DIRECTORY_HEADER.to_vec();
    for member in members {
        check_deadline(deadline)?;
        let name = match wrapper {
            Some(root) if member.name == root => continue,
            Some(_) => member.name.split_once('/').ok_or_else(invalid_zip)?.1,
            None => &member.name,
        };
        let mut file = zip.by_index(member.index).map_err(|_| invalid_zip())?;
        let overhead = 1 + 2 + 4 + name.len() + 8;
        let remaining = MAX_ASSET_BYTES
            .checked_sub(output.len() + overhead)
            .ok_or_else(too_large)?;
        if file.size() > remaining as u64 {
            return Err(too_large());
        }
        output.push(u8::from(!member.directory));
        output.extend_from_slice(&member.executable.to_le_bytes());
        output.extend_from_slice(&(name.len() as u32).to_le_bytes());
        output.extend_from_slice(name.as_bytes());
        output.extend_from_slice(&file.size().to_le_bytes());
        let actual = (&mut file)
            .take(remaining as u64 + 1)
            .read_to_end(&mut output)
            .map_err(|_| invalid_zip())?;
        if actual > remaining {
            return Err(too_large());
        }
        if actual as u64 != file.size() {
            return Err(invalid_zip());
        }
    }
    if output.len() == DIRECTORY_HEADER.len() {
        return Err(invalid_zip());
    }
    Ok(PackedAsset::from_archive(output))
}

// The ZIP reader can fall back to an earlier end record. Preflight each
// plausible record at the fixed archive offset before it can size an index.
fn member_count(bytes: &[u8], deadline: Instant) -> Result<usize, DeviceError> {
    fn u16_at(bytes: &[u8], offset: usize) -> u16 {
        u16::from_le_bytes([bytes[offset], bytes[offset + 1]])
    }
    fn u32_at(bytes: &[u8], offset: usize) -> u32 {
        u32::from_le_bytes(
            bytes[offset..offset + 4]
                .try_into()
                .expect("fixed-width record"),
        )
    }
    fn u64_at(bytes: &[u8], offset: usize) -> u64 {
        u64::from_le_bytes(
            bytes[offset..offset + 8]
                .try_into()
                .expect("fixed-width record"),
        )
    }
    const END_SIZE: usize = 22;
    let mut final_count = None;
    for (position, end) in bytes.windows(END_SIZE).enumerate() {
        if position % 65536 == 0 {
            check_deadline(deadline)?;
        }
        if !end.starts_with(b"PK\x05\x06") {
            continue;
        }
        let end_of_comment = position + END_SIZE + usize::from(u16_at(end, 20));
        if end_of_comment > bytes.len() {
            continue;
        }
        let zip64 = position
            .checked_sub(20)
            .and_then(|start| bytes.get(start..position))
            .filter(|locator| locator.starts_with(b"PK\x06\x07"))
            .and_then(|locator| usize::try_from(u64_at(locator, 8)).ok())
            .and_then(|start| bytes.get(start..position))
            .and_then(|record| record.first_chunk::<56>())
            .filter(|record| record.starts_with(b"PK\x06\x06"));
        let (count, directory) = zip64.map_or_else(
            || (u64::from(u16_at(end, 10)), u64::from(u32_at(end, 16))),
            |zip64| (u64_at(zip64, 32), u64_at(zip64, 48)),
        );
        let plausible = usize::try_from(directory)
            .ok()
            .filter(|offset| *offset < position)
            .and_then(|offset| bytes.get(offset..))
            .is_some_and(|directory| directory.starts_with(b"PK\x01\x02"));
        if plausible && count > MAX_ENTRIES as u64 {
            return Err(too_large());
        }
        if end_of_comment == bytes.len() && plausible {
            final_count = usize::try_from(count).ok();
        }
    }
    final_count.ok_or_else(invalid_zip)
}

fn check_deadline(deadline: Instant) -> Result<(), DeviceError> {
    if Instant::now() >= deadline {
        return Err(DeviceError::before_send("REQUEST_EXPIRED"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::Write, time::Duration};
    use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

    fn zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = ZipWriter::new(Cursor::new(Vec::new()));
        for (name, contents) in entries {
            let options =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            if name.ends_with('/') {
                builder.add_directory(*name, options).unwrap();
            } else {
                builder.start_file(*name, options).unwrap();
                builder.write_all(contents).unwrap();
            }
        }
        builder.finish().unwrap().into_inner()
    }

    #[test]
    fn escaped_colon_does_not_turn_a_posix_path_into_a_drive() {
        let Location::Locator(posix) = split_locator("file://build/C%3A/work") else {
            unreachable!()
        };
        let Location::Locator(windows) = split_locator("file://build/C:/work") else {
            unreachable!()
        };
        assert_eq!(device_path(&posix, None).as_deref(), Some("/C:/work"));
        assert_eq!(device_path(&windows, None).as_deref(), Some("C:/work"));
    }

    // @scenario versioned-zip-resource-root@06d3b6195ec1fea0
    #[test]
    fn package_root_is_flattened_exactly_once() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let flat = zip(&[("SKILL.md", b"skill"), ("examples/", b"")]);
        let wrapped = zip(&[
            ("repo/", b""),
            ("repo/SKILL.md", b"skill"),
            ("repo/examples/", b""),
        ]);
        let implied = zip(&[("repo/SKILL.md", b"skill"), ("repo/examples/", b"")]);
        let nested = zip(&[
            ("repo/inner/SKILL.md", b"skill"),
            ("repo/inner/examples/", b""),
        ]);
        let pack = |bytes: &[u8]| pack_zip(bytes, deadline);
        let expected = pack(&flat).unwrap();
        assert_eq!(pack(&wrapped).unwrap().bytes(), expected.bytes());
        assert_eq!(pack(&implied).unwrap().bytes(), expected.bytes());
        assert!(
            pack(&nested)
                .unwrap()
                .bytes()
                .windows(b"inner/SKILL.md".len())
                .any(|chunk| chunk == b"inner/SKILL.md")
        );
        assert!(pack(&zip(&[("repo/../SKILL.md", b"outside")])).is_err());
        assert!(pack(&zip(&[("repo/a", b"file"), ("repo/a/b", b"conflict")])).is_err());
        let mut duplicate = zip(&[("repo/a", b"first"), ("repo/b", b"second")]);
        for index in 0..duplicate.len().saturating_sub(5) {
            if &duplicate[index..index + 6] == b"repo/b" {
                duplicate[index + 5] = b'a';
            }
        }
        assert!(pack(&duplicate).is_err());
    }
}
