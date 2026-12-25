use std::{
    collections::HashMap,
    fs::{self, ReadDir},
    iter::Peekable,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{Fault, files};

const DEFAULT_PAGE_SIZE: usize = 128;
const MAX_PAGE_SIZE: usize = 256;
const MAX_INLINE_ENTRIES: usize = 16384;
const CURSOR_LIFETIME: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageRequest {
    #[serde(default = "default_page_size")]
    limit: usize,
    #[serde(default, deserialize_with = "files::present")]
    cursor: Option<String>,
}

fn default_page_size() -> usize {
    DEFAULT_PAGE_SIZE
}

#[derive(Serialize)]
pub(crate) struct PageReply {
    next_cursor: Option<String>,
}

#[derive(Serialize)]
struct FileEntry {
    name: String,
    #[serde(rename = "type")]
    kind: &'static str,
    size: u64,
    modified_at: String,
}

struct Listing {
    path_binding: [u8; 32],
    resolved: PathBuf,
    #[cfg(unix)]
    identity: (u64, u64),
    entries: Peekable<ReadDir>,
    started_at: Instant,
}

/// Each cursor owns a device-side directory iterator. Cursors expire and a
/// successful continuation consumes its cursor. The listing is a live view.
#[derive(Clone)]
pub(super) struct DirectoryPages {
    listings: Arc<Mutex<HashMap<String, Listing>>>,
    unpaged_limit: usize,
}

impl Default for DirectoryPages {
    fn default() -> Self {
        Self {
            listings: Arc::default(),
            unpaged_limit: MAX_PAGE_SIZE,
        }
    }
}

impl DirectoryPages {
    pub(super) fn http() -> Self {
        Self {
            listings: Arc::default(),
            unpaged_limit: MAX_INLINE_ENTRIES,
        }
    }

    pub(super) fn list(
        &self,
        raw_params: &RawValue,
        raw_page: Option<&RawValue>,
    ) -> Result<(Value, Option<PageReply>), Fault> {
        let params: files::PathParams = files::parse(raw_params)?;
        let target = files::target(&params.root, &params.path)?;
        let page = raw_page.map(parse_page).transpose()?;
        let path_binding = bind_path(&params);
        self.listings.lock().unwrap()
            .retain(|_, listing| listing.started_at.elapsed() < CURSOR_LIFETIME);
        let mut listing = if let Some(cursor) = page.as_ref().and_then(|page| page.cursor.as_ref())
        {
            self.resume(cursor, path_binding, &target)?
        } else {
            Listing::open(path_binding, &target)?
        };

        let limit = page.as_ref().map_or(self.unpaged_limit, |page| page.limit);
        let mut entries = listing.read_page(limit)?;
        let more = listing.entries.peek().is_some();
        let pagination = if page.is_some() {
            let next_cursor = if more {
                Some(self.save(listing)?)
            } else {
                None
            };
            Some(PageReply { next_cursor })
        } else if more {
            return Err(Fault::rejected(
                "RESOURCE_EXHAUSTED",
                "Directory requires Local pagination",
            ));
        } else {
            entries.sort_unstable_by(|left, right| left.name.cmp(&right.name));
            None
        };
        Ok((json!({"entries": entries}), pagination))
    }

    fn resume(
        &self,
        cursor: &str,
        path_binding: [u8; 32],
        target: &std::path::Path,
    ) -> Result<Listing, Fault> {
        let listing = {
            let mut listings = self.listings.lock().unwrap();
            let listing = listings.get(cursor).ok_or_else(invalid_cursor)?;
            if listing.path_binding != path_binding {
                return Err(invalid_cursor());
            }
            listings.remove(cursor).ok_or_else(invalid_cursor)?
        };
        let resolved = fs::canonicalize(target).map_err(files::file_error)?;
        if listing.resolved != resolved {
            return Err(changed_directory());
        }
        #[cfg(unix)]
        if listing.identity
            != directory_identity(&fs::metadata(&resolved).map_err(files::file_error)?)
        {
            return Err(changed_directory());
        }
        Ok(listing)
    }

    fn save(&self, listing: Listing) -> Result<String, Fault> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| {
            Fault::failed(
                "DEVICE_UNAVAILABLE",
                "Could not allocate a Local directory cursor",
                false,
            )
        })?;
        let cursor = format!("{:032x}", u128::from_be_bytes(nonce));
        let mut listings = self.listings.lock().unwrap();
        if listings.contains_key(&cursor) {
            return Err(Fault::failed(
                "DEVICE_UNAVAILABLE",
                "Could not allocate a distinct Local directory cursor",
                false,
            ));
        }
        listings.insert(cursor.clone(), listing);
        Ok(cursor)
    }
}

impl Listing {
    fn open(path_binding: [u8; 32], target: &std::path::Path) -> Result<Self, Fault> {
        let resolved = fs::canonicalize(target).map_err(files::file_error)?;
        let metadata = fs::metadata(&resolved).map_err(files::file_error)?;
        if !metadata.is_dir() {
            return Err(Fault::failed(
                "NOT_A_DIRECTORY",
                "Local listing requires a directory",
                false,
            ));
        }
        let entries = fs::read_dir(&resolved)
            .map_err(files::file_error)?
            .peekable();
        #[cfg(unix)]
        let identity = {
            let before = directory_identity(&metadata);
            let after = directory_identity(&fs::metadata(&resolved).map_err(files::file_error)?);
            if before != after {
                return Err(changed_directory());
            }
            before
        };
        Ok(Self {
            path_binding,
            resolved,
            #[cfg(unix)]
            identity,
            entries,
            started_at: Instant::now(),
        })
    }

    fn read_page(&mut self, limit: usize) -> Result<Vec<FileEntry>, Fault> {
        let mut page = Vec::with_capacity(limit);
        // Bound the number of directory entries inspected, including those that
        // v11 cannot express. DirEntry::metadata does not dereference symlinks.
        for entry in self.entries.by_ref().take(limit) {
            let entry = entry.map_err(files::file_error)?;
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(files::file_error(error)),
            };
            let kind = if metadata.is_file() {
                "file"
            } else if metadata.is_dir() {
                "dir"
            } else if metadata.file_type().is_symlink() {
                "symlink"
            } else {
                continue;
            };
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let size = files::checked_file_size(metadata.len())?;
            let modified_at = files::timestamp(metadata.modified().map_err(files::file_error)?)
                .map_err(files::file_error)?;
            page.push(FileEntry {
                name,
                kind,
                size,
                modified_at,
            });
        }
        Ok(page)
    }
}

fn parse_page(raw: &RawValue) -> Result<PageRequest, Fault> {
    if !raw.get().starts_with('{') {
        return Err(files::invalid("Local directory page must be an object"));
    }
    let page: PageRequest = files::parse(raw)?;
    if !(1..=MAX_PAGE_SIZE).contains(&page.limit) {
        return Err(files::invalid(
            "Local directory page limit is outside 1 through 256",
        ));
    }
    if page.cursor.as_ref().is_some_and(|cursor| {
        cursor.len() != 32
            || !cursor
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }) {
        return Err(invalid_cursor());
    }
    Ok(page)
}

fn bind_path(params: &files::PathParams) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update((params.root.len() as u64).to_le_bytes());
    digest.update(params.root.as_bytes());
    digest.update(params.path.as_bytes());
    digest.finalize().into()
}

#[cfg(unix)]
fn directory_identity(metadata: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (metadata.dev(), metadata.ino())
}

fn invalid_cursor() -> Fault {
    files::invalid("Unknown, expired, or mismatched Local directory cursor")
}

fn changed_directory() -> Fault {
    Fault::failed("FILE_CONFLICT", "Local listing directory changed", false)
}
