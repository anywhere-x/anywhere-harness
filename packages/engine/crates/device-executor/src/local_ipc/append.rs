//! Chunked append (DV-52): the segmented mode `file.write`, `asset.unpack` and
//! `asset.pack` share, selected by `params.mode`, and the one table of the
//! appends and snapshots in progress on a Runtime.
//!
//! A chunked append receives a whole in pieces: `begin` creates a private
//! temporary file in the target's own directory and hands back the `append_id`
//! of this one append; `append` adds one chunk to the end of that file and
//! hands back the accumulated length; `commit` checks the file against the
//! caller-declared whole and only then publishes it by one rename; `abort`
//! deletes it and changes nothing formal.
//!
//! A segmented pack sends a whole in pieces: `asset.pack begin` packs the
//! directory once into a private snapshot and hands back its id, length and
//! digest; `read` returns one range of it, with the range rules of `file.read`;
//! `abort` releases the snapshot. Reading changes nothing, so a pack has no
//! commit.
//!
//! Both live in one table, because one Runtime has one bounded set of entries
//! in progress: a transfer's source end and target end are two entries of it.
//! An entry is released only by an `abort` of its own primitive, so a source
//! device that serves `asset.pack` alone needs no grant of `asset.unpack` to
//! have its snapshots released.
//!
//! An entry in progress lives only in device memory ([`AppendRegistry`]), so it
//! is gone when the device restarts and its id is refused afterwards. A
//! leftover temporary file is therefore possible, never reused (a new `begin`
//! mints a new name and never looks an old one up). The table itself is
//! bounded: a `begin` past the entry cap is refused, and an entry nobody has
//! touched for the idle span is released as if it had been aborted. A leftover
//! temporary file is cleaned by the next `begin` in the same directory once it
//! is older than a day, unless an entry still live in the table names it: an
//! append in progress for more than a day is not residue. Its name is fixed
//! and recognisable for exactly that reason, and nothing without that name is
//! ever removed.

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{Fault, MAX_FILE_BYTES, MAX_FILE_WRITE_BYTES, files};
use crate::local_ipc::asset;

/// The fixed, recognisable name of every temporary file of a chunked append
/// or a segmented pack: this prefix, then 32 lower-case hex digits from the
/// device's own random.
pub(crate) const TEMP_PREFIX: &str = ".append-";
/// A leftover temporary file older than this is removed by the next `begin`
/// in its directory, unless a live entry of the table still names it.
const RESIDUE_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
/// The most appends and snapshots one Runtime keeps in progress at once. Each
/// holds one open file and one table entry, so the set is bounded: a `begin`
/// that would exceed it is refused with `RESOURCE_EXHAUSTED` and changes
/// nothing. Far above any honest transfer, which uses two.
pub const MAX_APPEND_ENTRIES: usize = 256;
/// How long an entry may go without any mode naming it before the Device
/// releases it itself. Long enough for a transfer that pauses between chunks
/// (the Engine may wait arbitrarily long, DV-52), short enough that an
/// abandoned entry cannot hold its file for the life of the Runtime.
pub const APPEND_IDLE_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_BASE64_CHUNK_BYTES: usize = MAX_FILE_WRITE_BYTES.div_ceil(3) * 4;

/// Which primitive an entry belongs to. The primitives share the state
/// machine but not their handles: an id opened by one is neither continued nor
/// released by another.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Primitive {
    Write,
    Unpack,
    Pack,
}

/// The in-progress appends and snapshots of one device Runtime, keyed by id.
///
/// Cloning shares the table: every dispatcher the Runtime serves a request
/// through must hold the same one, or a `begin` on one path could never be
/// continued on another. The table is never written to disk and never enters
/// a ledger. It holds at most [`MAX_APPEND_ENTRIES`] entries and releases one
/// that has been idle for [`APPEND_IDLE_AFTER`], so a Runtime that is never
/// told to abort cannot accumulate entries without end.
#[derive(Clone)]
pub(crate) struct AppendRegistry {
    entries: Arc<Mutex<HashMap<String, Entry>>>,
    /// The idle span the sweep holds entries to: [`APPEND_IDLE_AFTER`] for
    /// every Runtime. A test names a shorter one, because an `Instant` cannot
    /// predate the host's boot, so on a machine started less than a day ago no
    /// instant is a day old (Windows counts from boot, and overflows on the
    /// subtraction) and a day-idle entry cannot be written into the table.
    idle_after: Duration,
}

impl Default for AppendRegistry {
    fn default() -> Self {
        Self {
            entries: Arc::default(),
            idle_after: APPEND_IDLE_AFTER,
        }
    }
}

#[cfg(test)]
impl AppendRegistry {
    /// A registry that releases entries after the given idle span, so a test
    /// can wait the span out instead of writing an instant older than the host's boot.
    pub(crate) fn with_idle_after(idle_after: Duration) -> Self {
        Self {
            idle_after,
            ..Self::default()
        }
    }
}

/// One entry in progress: what the caller bound it to when it began, and the
/// temporary file. The file is complete from the start for a snapshot and
/// grows chunk by chunk for an append.
struct Entry {
    primitive: Primitive,
    /// The data root exactly as the `begin` spelled it, and the target under
    /// its resolved name. A later mode must name both again, so an id is never
    /// a handle to a target the caller did not open.
    root: String,
    target: PathBuf,
    temp: PathBuf,
    file: File,
    /// The bytes of the file so far: the accumulated length of an append, the
    /// whole length of a snapshot.
    size: u64,
    /// The digest of everything written so far, carried forward chunk by chunk
    /// so `commit` checks the whole without reading the file again.
    hash: Sha256,
    /// When a mode last named this entry. An entry nobody has named for
    /// [`APPEND_IDLE_AFTER`] is released by the next `begin`, whatever
    /// directory that `begin` is in: the sweep is the one place that walks
    /// the whole table, so it is the one place an abandoned entry is noticed.
    idle_since: Instant,
}

/// The parameter shape the modes share, before each mode's own keys.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModeParams {
    root: String,
    #[serde(default, deserialize_with = "files::present")]
    path: Option<String>,
    #[serde(default, deserialize_with = "files::present")]
    name: Option<String>,
    mode: Mode,
    #[serde(default, deserialize_with = "files::present")]
    append_id: Option<String>,
    #[serde(default, deserialize_with = "files::present")]
    data_b64: Option<String>,
    #[serde(default, deserialize_with = "files::present")]
    size: Option<u64>,
    #[serde(default, deserialize_with = "files::present")]
    content_hash: Option<String>,
    #[serde(default, deserialize_with = "files::present")]
    offset: Option<u64>,
    #[serde(default, deserialize_with = "files::present")]
    length: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Begin,
    Append,
    Commit,
    Abort,
    Read,
}

/// Which primitive, and so which target key, a segmented request addresses.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /// `file.write`, whose target is `path`.
    Write,
    /// `asset.unpack`, whose target is `name`.
    Unpack,
    /// `asset.pack`, whose source is `path`.
    Pack,
}

impl Target {
    fn primitive(self) -> Primitive {
        match self {
            Self::Write => Primitive::Write,
            Self::Unpack => Primitive::Unpack,
            Self::Pack => Primitive::Pack,
        }
    }
}

/// Whether `params` selects a segmented mode at all: it carries a `mode`.
pub(crate) fn selected(raw: &RawValue) -> bool {
    serde_json::from_str::<serde_json::Value>(raw.get())
        .ok()
        .is_some_and(|params| params.get("mode").is_some())
}

/// Serve one segmented mode for `target`, or `None` when `raw` carries no
/// `mode` at all and the primitive's ordinary semantics apply.
pub(crate) fn dispatch(
    registry: &AppendRegistry,
    target: Target,
    raw: &RawValue,
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<Value>, Fault> {
    if !selected(raw) {
        return Ok(None);
    }
    let params: ModeParams = parse_mode(raw, target)?;
    // Writes, reads and the residue scan run in bounded loops; a cancelled
    // request stops at the next step and leaves the entry exactly as the last
    // completed step had it.
    let result = match params.mode {
        Mode::Begin => registry.begin(target, &params, cancelled)?,
        Mode::Append => registry.append(target, &params)?,
        Mode::Commit => registry.commit(target, &params, cancelled)?,
        Mode::Abort => registry.abort(target, &params)?,
        Mode::Read => registry.read(&params, cancelled)?,
    };
    Ok(Some(result))
}

/// Decode the shared shape, refusing the keys that belong to no mode of this
/// primitive and the ones a mode does not take. Each mode is its own complete
/// parameter shape in the contract, so exactly one of them matches a request;
/// this reads that one shape and nothing beside it.
fn parse_mode(raw: &RawValue, target: Target) -> Result<ModeParams, Fault> {
    let params: ModeParams = files::parse(raw)?;
    // Every optional key of the shared shape, and whether this request carries it.
    let optional = [
        ("append_id", params.append_id.is_some()),
        ("data_b64", params.data_b64.is_some()),
        ("size", params.size.is_some()),
        ("content_hash", params.content_hash.is_some()),
        ("offset", params.offset.is_some()),
        ("length", params.length.is_some()),
    ];
    let carried: Vec<&'static str> = optional
        .iter()
        .filter(|(_, present)| *present)
        .map(|(name, _)| *name)
        .collect();
    // The target key of this primitive is present and the other one is not.
    let own = match target {
        Target::Write | Target::Pack => params.path.is_some() && params.name.is_none(),
        Target::Unpack => params.name.is_some() && params.path.is_none(),
    };
    // The exact optional keys each mode takes, by the contract's own shape.
    let shape: &'static [&'static str] = match (target, params.mode) {
        (Target::Write | Target::Unpack, Mode::Begin) => &[],
        (Target::Write | Target::Unpack, Mode::Append) => &["append_id", "data_b64"],
        (Target::Write | Target::Unpack, Mode::Commit) => &["append_id", "size", "content_hash"],
        (Target::Write | Target::Unpack, Mode::Abort) => &["append_id"],
        (Target::Pack, Mode::Begin) => &[],
        (Target::Pack, Mode::Read) => &["append_id", "offset"],
        (Target::Pack, Mode::Abort) => &["append_id"],
        // A write has no read; a pack has no append or commit.
        _ => return Err(invalid()),
    };
    // Exactly the shape's keys, all of them: the request carries every key the
    // mode requires and no key it does not take. A read's `length` is the one
    // optional key, admitted beside its required two.
    let exact = match (target, params.mode) {
        (Target::Pack, Mode::Read) => {
            carried.iter().all(|name| matches!(*name, "append_id" | "offset" | "length"))
                && shape.iter().all(|required| carried.contains(required))
        }
        _ => carried.len() == shape.len() && shape.iter().all(|required| carried.contains(required)),
    };
    if !own || !exact {
        return Err(invalid());
    }
    Ok(params)
}

/// The one refusal of every malformed or misaddressed mode: a rejection, so
/// the operation is known not to have executed.
fn invalid() -> Fault {
    Fault::rejected("INVALID_ARGUMENT", "Invalid chunked append request")
}

fn conflict() -> Fault {
    Fault::rejected(
        "FILE_CONFLICT",
        "Chunked append does not match the declared size or content hash",
    )
}

fn too_large() -> Fault {
    Fault::rejected("RESOURCE_EXHAUSTED", "Chunk exceeds the Local write limit")
}

/// The most bytes one entry of `target` may accumulate. A `file.write` is
/// bounded by its frame cap chunk by chunk and has no separate whole; an
/// `asset.unpack` is bounded as one package, because its `commit` reads the
/// whole staged file back to validate and publish it, exactly as the ordinary
/// path decodes the whole `data_b64` (DV-52).
fn whole_limit(target: Target) -> Option<u64> {
    match target {
        Target::Write => None,
        // An unpack is bounded as one package, and a pack's snapshot is made
        // whole at `begin` under `asset.pack`'s own bounds; neither takes a chunk.
        Target::Unpack => Some(asset::ARCHIVE_BYTES as u64),
        Target::Pack => None,
    }
}

/// The target a mode names, before resolution: the path a write publishes to,
/// or the safe relative name of the copy an unpack publishes.
fn named(target: Target, root: &str, params: &ModeParams) -> Result<PathBuf, Fault> {
    match target {
        Target::Write | Target::Pack => files::target(root, params.path.as_deref().ok_or_else(invalid)?),
        Target::Unpack => {
            // The data root is taken as spelled by `asset.unpack`, and the
            // destination is the safe relative `name` below it. `relative`
            // refuses `.` and `..`, so no two spellings of one name differ.
            if !Path::new(root).is_absolute() || root.contains('\0') {
                return Err(files::invalid("Local work root must be an absolute device path"));
            }
            asset::destination(params.name.as_deref().ok_or_else(invalid)?)
        }
    }
}

impl AppendRegistry {
    /// `begin`: open a private temporary file in the target's directory. A
    /// pack packs the directory into it at once; a write or an unpack leaves
    /// it empty for the chunks to come.
    fn begin(
        &self,
        target: Target,
        params: &ModeParams,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let named = named(target, &params.root, params)?;
        // Entries nobody has named for the idle span are released first, so
        // the cap below counts only entries that are still somebody's: a
        // table full of abandoned entries reclaims them before it refuses.
        self.sweep();
        // The cap is consulted before anything is created, so a refused
        // `begin` leaves no temporary file behind. It is consulted again
        // under the lock that inserts the entry, because two `begin`s may
        // pass this check at once.
        if self.lock()?.len() >= MAX_APPEND_ENTRIES {
            return Err(Fault::rejected(
                "RESOURCE_EXHAUSTED",
                "Device append table is full",
            ));
        }
        // Residue of earlier entries that never finished is cleaned first, in
        // this one directory and of this device's own name only. A failure to
        // clean is not a reason to refuse: the new entry does not depend on it.
        let parent = publication_directory(target, &named, &params.root, params.name.as_deref(), cancelled)?;
        // A temporary file that an entry still in progress names is not
        // residue, however old it is: only the table's own live paths are
        // spared, and nothing else about a file is asked.
        clean_residue(&parent, &self.live_temporaries(), cancelled);
        // The target as the filesystem names it, so that another spelling of
        // the same path is recognised as the same target and no other is.
        let resolved = resolved_target(target, &named, &parent)?;
        let (temp, mut file) = create_temporary(&parent)?;
        let mut size = 0;
        let mut hash = Sha256::new();
        if target == Target::Pack {
            // The directory is packed once, into the file, under the same
            // bounds as one whole `asset.pack`.
            let bytes = asset::pack_directory(resolved.clone(), cancelled)?;
            hash.update(&bytes);
            size = bytes.len() as u64;
            file.write_all(&bytes).map_err(files::file_error)?;
            file.sync_all().map_err(files::file_error)?;
            // Range reads start from the beginning of what was written.
            file.rewind().map_err(files::file_error)?;
        }
        // The digest of the whole, taken from the carried-forward state before
        // the entry (and its hasher) moves into the table.
        let content_hash = format!("{:x}", hash.clone().finalize());
        let append_id = fresh_id()?;
        let mut entries = self.lock()?;
        // The cap, again under the lock that inserts: a concurrent `begin`
        // may have taken the last place since the check above. The temporary
        // file just created goes with the refusal, so a full table refuses
        // without leaving anything behind.
        let full = entries.len() >= MAX_APPEND_ENTRIES;
        // 128 random bits: two begins never share an id. The table is
        // consulted so the statement stays true rather than probable.
        let taken = entries.contains_key(&append_id);
        if full || taken {
            drop(entries);
            let _ = fs::remove_file(&temp);
            return Err(Fault::rejected(
                "RESOURCE_EXHAUSTED",
                if full {
                    "Device append table is full"
                } else {
                    "Device could not allocate a unique append id"
                },
            ));
        }
        entries.insert(
            append_id.clone(),
            Entry {
                primitive: target.primitive(),
                root: params.root.clone(),
                target: resolved,
                temp,
                file,
                size,
                hash,
                idle_since: Instant::now(),
            },
        );
        drop(entries);
        Ok(match target {
            Target::Write | Target::Unpack => json!({"append_id": append_id}),
            Target::Pack => json!({
                "append_id": append_id,
                "byte_length": size,
                "content_hash": content_hash,
            }),
        })
    }

    /// `append`: add one chunk to the end of the temporary file.
    fn append(&self, target: Target, params: &ModeParams) -> Result<Value, Fault> {
        let data_b64 = params.data_b64.as_deref().ok_or_else(invalid)?;
        if data_b64.len() > MAX_BASE64_CHUNK_BYTES {
            return Err(too_large());
        }
        let chunk = STANDARD
            .decode(data_b64)
            .map_err(|_| files::invalid("Invalid standard base64 chunk payload"))?;
        // The cap is on decoded bytes, so it is checked again once decoded.
        if chunk.len() > MAX_FILE_WRITE_BYTES {
            return Err(too_large());
        }
        let mut entries = self.lock()?;
        let append = self.locate(&mut entries, target, params)?;
        // The whole is bounded before anything is written, so a refused chunk
        // leaves the entry exactly as the last accepted chunk had it: same
        // bytes, same length, same digest, still open to an `abort` or to a
        // `commit` of what is already there (DV-52).
        if let Some(limit) = whole_limit(target) {
            let accumulated = append.size.saturating_add(chunk.len() as u64);
            if accumulated > limit {
                return Err(asset::archive_limit());
            }
        }
        append.idle_since = Instant::now();
        append.file.write_all(&chunk).map_err(files::file_error)?;
        append.hash.update(&chunk);
        append.size += chunk.len() as u64;
        Ok(json!({"append_id": params.append_id, "size": append.size}))
    }

    /// `commit`: check the whole against what the caller declared, then hand
    /// it to the primitive's own publication.
    fn commit(
        &self,
        target: Target,
        params: &ModeParams,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Value, Fault> {
        let size = params.size.ok_or_else(invalid)?;
        let content_hash = params.content_hash.as_deref().ok_or_else(invalid)?;
        if !files::valid_digest(content_hash) {
            return Err(files::invalid("Invalid chunked append content hash"));
        }
        let mut entries = self.lock()?;
        let append_id = params.append_id.clone().ok_or_else(invalid)?;
        let entry = self.locate(&mut entries, target, params)?;
        entry.idle_since = Instant::now();
        // The digest is carried forward from what was written, so the whole
        // file need not be read again; the file itself is still asked for its
        // length, so a temporary file changed behind the device's back cannot
        // publish under a stale tally.
        let on_disk = entry.file.metadata().map_err(files::file_error)?.len();
        let actual = format!("{:x}", entry.hash.clone().finalize());
        if size != entry.size || on_disk != entry.size || content_hash != actual {
            // Nothing is published and the append stays in progress, so the
            // caller can still abort it or commit it again with the right
            // declaration.
            return Err(conflict());
        }
        entry.file.sync_all().map_err(files::file_error)?;
        let result = match target {
            Target::Write => {
                // Capture the staged inode's time before publishing it. A
                // later writer may replace the destination immediately, and its
                // metadata belongs to that writer -- the same receipt an
                // ordinary write carries.
                let receipt = |file: &File| crate::local_ipc::timestamp(file.metadata()?.modified()?);
                let modified_at =
                    crate::publish_staged(&entry.target, &entry.temp, &entry.file, receipt)
                        .map_err(publication_fault)?;
                json!({
                    "ok": true,
                    "size": entry.size,
                    "content_hash": content_hash,
                    "modified_at": modified_at,
                })
            }
            Target::Unpack => {
                // The package is read back from the temporary file, which the
                // check above just proved to be the whole the caller declared.
                let bytes = read_from(&mut entry.file, 0, entry.size, cancelled)?;
                let name = params.name.as_deref().ok_or_else(invalid)?;
                asset::publish_package(&bytes, Path::new(&params.root), name, cancelled)?
            }
            // A snapshot has no commit: it was complete when it began.
            Target::Pack => return Err(invalid()),
        };
        // A write published its temporary file by renaming it away; an unpack
        // published a tree unpacked from it, so the file itself is now only
        // residue and is removed here. Either way nothing of the entry stays
        // in the table once its commit has published.
        let published = entries.remove(&append_id);
        if let Some(entry) = published.filter(|_| target == Target::Unpack) {
            let _ = fs::remove_file(&entry.temp);
        }
        Ok(result)
    }

    /// `abort`: end the entry an id names, and only the request that
    /// addresses it can: the same primitive, root and target as its `begin`.
    /// An append loses its temporary file and is forgotten; a snapshot is
    /// released by `asset.pack`'s own `abort`, so a source device needs no
    /// grant of another primitive to have its snapshots released. An id that
    /// is unknown or already finished answers `aborted` as well: the cleanup
    /// is idempotent, and the caller's purpose -- nothing of this entry
    /// remains -- is already true. An entry of another primitive, or one
    /// bound to another root or target, is another caller's in-flight work:
    /// the request is refused and that entry is left alone.
    fn abort(&self, target: Target, params: &ModeParams) -> Result<Value, Fault> {
        let append_id = params.append_id.as_deref().ok_or_else(invalid)?;
        let removed = {
            let mut entries = self.lock()?;
            match entries.get_mut(append_id) {
                Some(entry) if !entry_matches(Some(entry), target, params) => return Err(invalid()),
                Some(_) => entries.remove(append_id),
                None => None,
            }
        };
        if let Some(entry) = removed {
            // The entry is gone from the table whatever the filesystem says;
            // the file, now unnamed, is the residue rule's to clean.
            let _ = fs::remove_file(&entry.temp);
        }
        Ok(json!({"aborted": true}))
    }

    /// `read` (`asset.pack`): one range of the snapshot, by the range rules of
    /// `file.read`.
    fn read(&self, params: &ModeParams, cancelled: &dyn Fn() -> bool) -> Result<Value, Fault> {
        let offset = params.offset.ok_or_else(invalid)?;
        if offset > files::MAX_SAFE_INTEGER
            || params.length.is_some_and(|length| length > files::MAX_SAFE_INTEGER)
        {
            return Err(invalid());
        }
        let mut entries = self.lock()?;
        let entry = self.locate(&mut entries, Target::Pack, params)?;
        entry.idle_since = Instant::now();
        let size = entry.size;
        // An omitted length reads at most the device read cap.
        let length = params.length.unwrap_or(MAX_FILE_BYTES as u64).min(MAX_FILE_BYTES as u64);
        // Reading advances this handle and nothing else, so the entry's own
        // position is restored afterwards: a snapshot is read in any order.
        let bytes = read_from(&mut entry.file, offset, length.min(size.saturating_sub(offset)), cancelled)?;
        let next_offset = offset + bytes.len() as u64;
        Ok(json!({
            "delivery": "inline", "size": size, "byte_length": bytes.len(),
            "offset": offset, "next_offset": next_offset, "eof": next_offset >= size,
            "data_b64": STANDARD.encode(&bytes),
        }))
    }

    fn lock(&self) -> Result<MutexGuard<'_, HashMap<String, Entry>>, Fault> {
        self.entries.lock().map_err(|_| {
            Fault::failed("DEVICE_UNAVAILABLE", "Device append table is unavailable", false)
        })
    }

    /// The entry an id names, refusing an id that is unknown, that belongs to
    /// another primitive, or that names another root or target than its
    /// `begin` did.
    fn locate<'a>(
        &self,
        entries: &'a mut HashMap<String, Entry>,
        target: Target,
        params: &ModeParams,
    ) -> Result<&'a mut Entry, Fault> {
        let append_id = params.append_id.as_deref().ok_or_else(invalid)?;
        let entry = entries.get_mut(append_id).ok_or_else(invalid)?;
        if !entry_matches(Some(entry), target, params) {
            return Err(invalid());
        }
        Ok(entry)
    }

    /// Release every entry that no mode has named for the idle span
    /// ([`APPEND_IDLE_AFTER`]). Called before the next `begin`, so a transfer
    /// abandoned without an `abort` -- its caller vanished, or lost the id --
    /// cannot hold its file and its table place for the life of the Runtime.
    /// The entries are taken out under the lock and their files removed
    /// after it, exactly as an `abort` of each would have done. A poisoned
    /// table is left for `lock` to report.
    fn sweep(&self) {
        let now = Instant::now();
        let expired: Vec<Entry> = {
            let Ok(mut entries) = self.entries.lock() else {
                return;
            };
            let stale: Vec<String> = entries
                .iter()
                .filter(|(_, entry)| now.saturating_duration_since(entry.idle_since) >= self.idle_after)
                .map(|(id, _)| id.clone())
                .collect();
            stale
                .into_iter()
                .filter_map(|id| entries.remove(&id))
                .collect()
        };
        for entry in expired {
            let _ = fs::remove_file(&entry.temp);
        }
    }

    /// The paths of every temporary file a live entry names. The residue scan
    /// spares exactly these, whatever their age: an append in progress for
    /// longer than the residue span is still in progress, and unlinking its
    /// file would let every later `append` answer a length for bytes that no
    /// path names, until a `commit` fails on a target that is not there.
    fn live_temporaries(&self) -> Vec<PathBuf> {
        self.entries
            .lock()
            .map(|entries| entries.values().map(|entry| entry.temp.clone()).collect())
            .unwrap_or_default()
    }
}

/// Whether `entry` is the one a request to `target` addresses: the same
/// primitive, the same data root as spelled, and the same resolved target.
fn entry_matches(entry: Option<&Entry>, target: Target, params: &ModeParams) -> bool {
    let Some(entry) = entry else { return false };
    if entry.primitive != target.primitive() || entry.root != params.root {
        return false;
    }
    let Ok(named) = named(target, &params.root, params) else {
        return false;
    };
    match target {
        Target::Write | Target::Pack => {
            // Resolve the named path the way `begin` resolved the stored one,
            // so `dir/../dir/x` and `dir/x` are one target and
            // `dir/other.bin` is not. The parent exists: `begin` made it, or
            // it is the packed source's own. (A pack's source directory is
            // spelled under the data root as given, while the stored target
            // hangs under the resolved parent; on Windows the two spellings
            // differ by the verbatim prefix, so the comparison has to resolve.)
            let Ok(parent) = leaf_directory(&named) else { return false };
            crate::resolve_target(&parent)
                .ok()
                .and_then(|parent| named.file_name().map(|leaf| parent.join(leaf)))
                .is_some_and(|resolved| resolved == entry.target)
        }
        Target::Unpack => named == entry.target,
    }
}

/// An id no entry holds: 128 bits from the device's own random, spelled as 32
/// lower-case hex digits. It is never derived from anything a caller sent, so
/// it cannot be chosen or predicted from outside.
fn fresh_id() -> Result<String, Fault> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(|_| {
        Fault::rejected("DEVICE_UNAVAILABLE", "Device could not allocate an append id")
    })?;
    Ok(format!("{:032x}", u128::from_be_bytes(nonce)))
}

/// A temporary file private to the device account, in `parent`, under the
/// recognisable name. Created exclusively and never followed, so a leftover
/// or a planted entry of the same name cannot be opened by mistake.
fn create_temporary(parent: &Path) -> Result<(PathBuf, File), Fault> {
    // Read as well as write: a snapshot is written once and then read back in
    // ranges through this very handle, by the identity of the file it wrote.
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Private to the device account: no other account may read or write
        // the whole while it is being assembled.
        options.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // The same rights an ordinary publication's staged handle takes --
        // the data write, the DELETE publication right and WRITE_DAC to carry
        // a destination ACL onto the file -- plus read, for a snapshot's
        // range reads. The file is private through the directory's ACL.
        options.access_mode(
            0x8000_0000 | 0x4000_0000 | 0x0001_0000 | 0x0004_0000 | 0x0008_0000 | 0x0002_0000 | 0x0010_0000,
        );
    }
    // 128 attempts, as the staged writer of an ordinary publication allows.
    for _ in 0..128 {
        let path = parent.join(format!("{TEMP_PREFIX}{}", fresh_id()?));
        match options.open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(files::file_error(error)),
        }
    }
    Err(Fault::rejected(
        "RESOURCE_EXHAUSTED",
        "Device could not allocate a temporary file",
    ))
}

/// The directory the temporary file of a `begin` lives in: the target's own
/// directory, created when missing by the rule the target's primitive follows.
fn publication_directory(
    target: Target,
    named: &Path,
    root: &str,
    name: Option<&str>,
    cancelled: &dyn Fn() -> bool,
) -> Result<PathBuf, Fault> {
    match target {
        // A write creates a missing parent with the account's default access,
        // as its ordinary publication does. A pack's source exists, so its
        // parent does too; nothing is created, and the snapshot is placed
        // beside the source rather than inside it, so the pack never packs
        // its own snapshot.
        Target::Write | Target::Pack => {
            let parent = leaf_directory(named)?;
            fs::create_dir_all(&parent).map_err(files::file_error)?;
            crate::resolve_target(&parent).map_err(files::file_error)
        }
        // An unpack's namespace is private, component by component, and is
        // made by the unpack's own code so that both paths make the same one.
        Target::Unpack => asset::publication_directory(
            Path::new(root),
            name.ok_or_else(invalid)?,
            cancelled,
        ),
    }
}

/// The target under its resolved name: the canonical parent joined with the
/// declared leaf. A symlinked or dotted parent resolves; the leaf is kept as
/// declared for an unpack, whose name cannot be spelled two ways.
fn resolved_target(target: Target, named: &Path, parent: &Path) -> Result<PathBuf, Fault> {
    match target {
        Target::Write | Target::Pack => Ok(parent.join(
            named
                .file_name()
                .ok_or_else(|| files::invalid("Local work path must end in a file name"))?,
        )),
        Target::Unpack => Ok(named.to_path_buf()),
    }
}

/// The directory a path is published into or sits in: the path with its final
/// component taken off. The final component must be a file name, not a trailing
/// separator or a dot component, exactly as an ordinary publication requires of
/// its target.
fn leaf_directory(path: &Path) -> Result<PathBuf, Fault> {
    let not_a_name = || files::invalid("Local work path must end in a file name");
    let last = path
        .as_os_str()
        .as_encoded_bytes()
        .rsplit(|byte| std::path::is_separator(char::from(*byte)))
        .next();
    if matches!(last, None | Some(b"" | b"." | b"..")) {
        return Err(not_a_name());
    }
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .ok_or_else(not_a_name)
}

/// The most entries one residue scan looks at, so a `begin` in a huge
/// directory does not turn into a walk of it. The Device's own temporary
/// files are few; a directory that holds more entries than this is the
/// caller's, and its residue is left for a quieter moment.
const MAX_RESIDUE_SCAN: usize = 10_000;

/// Remove the device's own leftover temporary files in `directory` whose
/// modification time is older than a day, and that no entry in progress
/// names. Nothing else is touched: not an entry without the exact name, not a
/// directory, not a young file, and not the temporary file of an append or
/// snapshot still live in the table, however old it is. The age alone would
/// not tell residue from an append that has simply been open for more than a
/// day: the table does. A failure to clean -- an unreadable directory, a
/// cancelled request, a scan past its bound -- is swallowed: the caller's
/// `begin` does not depend on it.
fn clean_residue(directory: &Path, live: &[PathBuf], cancelled: &dyn Fn() -> bool) {
    let deadline = SystemTime::now()
        .checked_sub(RESIDUE_AFTER)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    for (index, entry) in entries.flatten().enumerate() {
        // A cancelled `begin` stops the scan here; the residue it did not
        // reach is still there for the next one.
        if index >= MAX_RESIDUE_SCAN || cancelled() {
            return;
        }
        // The name is the whole authority to remove: the fixed prefix and
        // then exactly 32 lower-case hex digits.
        if !is_temp_name(&entry.file_name()) {
            continue;
        }
        // An entry still in progress owns its file until it is finished,
        // aborted or expired; age is not a verdict on it.
        if live.iter().any(|path| path == &entry.path()) {
            continue;
        }
        match entry.metadata() {
            Ok(metadata)
                if metadata.is_file()
                    && metadata.modified().map(|time| time <= deadline).unwrap_or(false) =>
            {
                let _ = fs::remove_file(entry.path());
            }
            _ => (),
        }
    }
}

/// Whether `name` is the shape this device gives its temporary files:
/// `.append-` followed by exactly 32 lower-case hex digits.
pub(crate) fn is_temp_name(name: &std::ffi::OsStr) -> bool {
    let Some(text) = name.to_str() else {
        return false;
    };
    text.strip_prefix(TEMP_PREFIX).is_some_and(|suffix| {
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

/// Read at most `length` bytes starting at `offset` of a file through the
/// handle the entry already holds, restoring the handle's position. The read
/// runs in bounded steps that observe cancellation.
fn read_from(
    file: &mut File,
    offset: u64,
    length: u64,
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<u8>, Fault> {
    let saved = file.stream_position().map_err(files::file_error)?;
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 256 * 1024];
    let outcome = read_bounded(file, offset, length, &mut bytes, &mut buffer, cancelled);
    // The handle is shared by every later read of this entry, so its position
    // is put back whether or not this one succeeded.
    let restored = file.seek(SeekFrom::Start(saved)).map_err(files::file_error);
    outcome?;
    restored?;
    Ok(bytes)
}

/// The bounded read itself, into `bytes`.
fn read_bounded(
    file: &mut File,
    offset: u64,
    length: u64,
    bytes: &mut Vec<u8>,
    buffer: &mut [u8; 256 * 1024],
    cancelled: &dyn Fn() -> bool,
) -> Result<(), Fault> {
    file.seek(SeekFrom::Start(offset)).map_err(files::file_error)?;
    while (bytes.len() as u64) < length {
        if cancelled() {
            return Err(Fault::rejected("RESOURCE_EXHAUSTED", "Chunked append was cancelled"));
        }
        let remaining = length - bytes.len() as u64;
        let want = remaining.min(buffer.len() as u64) as usize;
        let count = file.read(&mut buffer[..want]).map_err(files::file_error)?;
        if count == 0 {
            // The file ended before the range did.
            break;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    Ok(())
}

/// The fault of a refused staged publication, with the same identities an
/// ordinary `file.write` reports for the same underlying failure.
fn publication_fault(failure: crate::PublishError) -> Fault {
    if failure.maybe_published {
        return Fault::failed("RESULT_UNKNOWN", "Local file publication is unconfirmed", true);
    }
    if failure.source.kind() == io::ErrorKind::AlreadyExists {
        return Fault::failed("FILE_CONFLICT", "The destination already exists", false);
    }
    files::file_error(failure.source)
}

#[cfg(test)]
mod tests {
    use super::*;

    // @proves DV-52
    //
    // The name rule is the whole authority to remove residue, so it is pinned
    // on its own: exactly the prefix and 32 lower-case hex digits, nothing
    // that merely resembles it.
    #[test]
    fn a_temporary_name_is_the_prefix_and_exactly_32_lower_case_hex_digits() {
        for name in [
            format!("{TEMP_PREFIX}{}", "0".repeat(32)),
            format!("{TEMP_PREFIX}{}", "f".repeat(32)),
            format!("{TEMP_PREFIX}0123456789abcdef0123456789abcdef"),
        ] {
            assert!(is_temp_name(std::ffi::OsStr::new(&name)), "{name}");
        }
        for name in [
            format!("{TEMP_PREFIX}{}", "0".repeat(31)),
            format!("{TEMP_PREFIX}{}", "0".repeat(33)),
            format!("{TEMP_PREFIX}{}", "A".repeat(32)),
            format!("{TEMP_PREFIX}{}", "g".repeat(32)),
            format!("{TEMP_PREFIX}short"),
            TEMP_PREFIX.to_owned(),
            format!("x{TEMP_PREFIX}{}", "0".repeat(32)),
            format!(".appendix-{}", "0".repeat(32)),
            "0".repeat(32),
            "target.bin".to_owned(),
            String::new(),
        ] {
            assert!(!is_temp_name(std::ffi::OsStr::new(&name)), "{name}");
        }
        // A name that is not UTF-8 is not this device's, which always spells
        // its names in ASCII.
        #[cfg(unix)]
        assert!(!is_temp_name(std::os::unix::ffi::OsStrExt::from_bytes(
            format!("{TEMP_PREFIX}").as_bytes()
        )));
    }

    // @proves DV-52
    //
    // A request may be cancelled while a range read is in flight. The read
    // stops, answers a rejection (nothing was executed), and leaves the
    // snapshot exactly as it was: the next read, in either direction, returns
    // the same bytes it would have.
    #[test]
    fn a_cancelled_read_is_refused_and_leaves_the_snapshot_untouched() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let source = root.join("source");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("note"), vec![b'x'; 4096]).unwrap();
        // `Fault` has no Debug by design, so a result is unwrapped through its
        // code rather than with `unwrap`, which would need one.
        fn ok(result: Result<Value, Fault>) -> Value {
            result.map_err(|fault| fault.error.code).expect("the request completes")
        }
        let registry = AppendRegistry::default();
        let params = |mode, append_id: Option<&str>, offset: Option<u64>| ModeParams {
            root: root.to_str().unwrap().to_owned(),
            path: Some(source.to_str().unwrap().to_owned()),
            name: None,
            mode,
            append_id: append_id.map(str::to_owned),
            data_b64: None,
            size: None,
            content_hash: None,
            offset,
            length: offset.map(|_| 64),
        };
        let begun = ok(registry.begin(Target::Pack, &params(Mode::Begin, None, None), &|| false));
        let append_id = begun["append_id"].as_str().unwrap().to_owned();
        // The snapshot is the encoded `directory-v1` package, which is longer
        // than the one file it carries; its length is the receipt's own.
        let snapshot_len = begun["byte_length"].as_u64().unwrap();
        assert!(snapshot_len > 4096, "{snapshot_len}");
        let read = |offset: u64, cancelled: &dyn Fn() -> bool| {
            registry.read(&params(Mode::Read, Some(&append_id), Some(offset)), cancelled)
        };
        let before = ok(read(0, &|| false));
        assert_eq!(before["byte_length"], 64);
        let cancelled = match read(8, &|| true) {
            Err(fault) => fault,
            Ok(value) => panic!("a cancelled read completed: {value}"),
        };
        assert_eq!(cancelled.error.code, "RESOURCE_EXHAUSTED");
        assert!(cancelled.rejected, "a cancelled read is known not to have executed");
        // The snapshot is untouched, and the handle's position was restored
        // even though the read was refused.
        assert_eq!(ok(read(0, &|| false)), before);
        // A range that runs past the end is clipped to the snapshot.
        let tail = ok(read(snapshot_len - 6, &|| false));
        assert_eq!(tail["byte_length"], 6);
        assert_eq!(tail["eof"], true);
        assert_eq!(
            STANDARD.decode(tail["data_b64"].as_str().unwrap()).unwrap(),
            &vec![b'x'; 4096][4090..]
        );
        // The snapshot file is still there, beside the source it was packed
        // from (never inside it), and the id is still live.
        let names: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}");
        assert_eq!(names.iter().filter(|name| is_temp_name(name)).count(), 1);
        assert_eq!(fs::read_dir(&source).unwrap().count(), 1, "the source was not written into");
    }

    // @proves DV-52
    //
    // An entry nobody names for the idle span is released by the next
    // `begin`, exactly as an abort would have released it: gone from the
    // table, its temporary file removed, its id refused afterwards. An entry
    // that was named inside the span is kept. The clock is the entry's own
    // idle marker, set here directly, because the span is a day.
    #[test]
    fn an_entry_idle_past_the_span_is_released_by_the_next_begin() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let source = root.join("source");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("note"), b"kept").unwrap();
        let code = |result: Result<Value, Fault>| result.map_err(|fault| fault.error.code.to_owned());
        // The span is waited out rather than backdated: see the field on the registry.
        const IDLE: Duration = Duration::from_millis(300);
        let past_the_span = || std::thread::sleep(IDLE + Duration::from_millis(150));
        let registry = AppendRegistry::with_idle_after(IDLE);
        let params = |path: &str, mode, append_id: Option<&str>| ModeParams {
            root: root.to_str().unwrap().to_owned(),
            path: Some(path.to_owned()),
            name: None,
            mode,
            append_id: append_id.map(str::to_owned),
            data_b64: None,
            size: None,
            content_hash: None,
            offset: None,
            length: None,
        };
        let source_path = source.to_str().unwrap();
        let never = || false;
        let begin = |target: Target, path: &str| {
            let begun = code(registry.begin(target, &params(path, Mode::Begin, None), &never)).unwrap();
            begun["append_id"].as_str().unwrap().to_owned()
        };
        // The temporary file an entry names, read from the table by its id.
        let temporary = |registry: &AppendRegistry, id: &str| {
            registry.entries.lock().unwrap().get(id).unwrap().temp.clone()
        };
        let abandoned = begin(Target::Write, "abandoned.bin");
        let abandoned_temp = temporary(&registry, &abandoned);
        // The span is waited out before anything else is begun, so the next
        // `begin` is the one that finds exactly one entry past the span.
        past_the_span();
        let fresh = begin(Target::Write, "fresh.bin");
        assert_eq!(registry.live_temporaries().len(), 1, "one released, one begun");
        {
            let table = registry.entries.lock().unwrap();
            assert!(table.get(&abandoned).is_none(), "the idle entry is gone from the table");
            assert!(table.contains_key(&fresh));
        }
        let fresh_temp = temporary(&registry, &fresh);
        let snapshot = begin(Target::Pack, source_path);
        let snapshot_temp = temporary(&registry, &snapshot);
        let fourth = begin(Target::Write, "fourth.bin");
        assert_eq!(registry.live_temporaries().len(), 3, "entries named inside the span are kept");
        {
            let table = registry.entries.lock().unwrap();
            assert!(table.contains_key(&fresh), "an entry named inside the span is kept");
            assert!(table.contains_key(&snapshot), "a snapshot inside the span is kept");
            assert!(table.contains_key(&fourth));
        }
        // The released entry's file went with it; the others' are still there.
        assert!(!abandoned_temp.exists(), "a released entry's temporary file was left behind");
        assert!(fresh_temp.exists());
        assert!(snapshot_temp.exists());
        // Its id is refused, as an unknown id is, by every mode of its primitive.
        let mut chunk = params("abandoned.bin", Mode::Append, Some(&abandoned));
        chunk.data_b64 = Some(STANDARD.encode(b"x"));
        assert_eq!(
            code(registry.append(Target::Write, &chunk)),
            Err("INVALID_ARGUMENT".to_owned())
        );
        // An abort of it is the idempotent cleanup, and changes nothing else.
        assert_eq!(
            code(registry.abort(Target::Write, &params("abandoned.bin", Mode::Abort, Some(&abandoned)))).unwrap(),
            json!({"aborted": true})
        );
        assert!(fresh_temp.exists() && snapshot_temp.exists());
        // Every entry past the span is released at once, the snapshot included.
        past_the_span();
        let fifth = begin(Target::Write, "fifth.bin");
        assert_eq!(registry.live_temporaries(), vec![temporary(&registry, &fifth)], "only the new entry is left");
        assert!(!fresh_temp.exists() && !snapshot_temp.exists(), "every idle entry is released");
        assert!(fs::read_dir(&source).unwrap().count() == 1, "the source was not written into");
    }

    // @proves DV-52
    //
    // The segmented `asset.unpack` exists for a package larger than one
    // frame, not for a package larger than `asset.unpack` accepts at all: the
    // ordinary path refuses a package past `ARCHIVE_BYTES`, and a `commit`
    // reads the whole staged file back into memory, so a chunk that would
    // carry the staged package past the same length is refused. The refusal
    // is `RESOURCE_EXHAUSTED`, and it lands before anything is written, so
    // the entry is exactly as the last accepted chunk had it and still open.
    //
    // Three boundaries: one byte under the limit a two-byte chunk is refused;
    // exactly the limit passes and publishes; one more byte is refused. The
    // limit is the ordinary path's own number, so the two cannot drift apart.
    #[test]
    fn a_chunked_unpack_accumulates_no_more_than_the_ordinary_archive_limit() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let code = |result: Result<Value, Fault>| result.map_err(|fault| fault.error.code.to_owned());
        let registry = AppendRegistry::default();
        let unpack = |mode, append_id: Option<&str>, data: Option<&[u8]>| ModeParams {
            root: root.to_str().unwrap().to_owned(),
            path: None,
            name: Some("copy".to_owned()),
            mode,
            append_id: append_id.map(str::to_owned),
            data_b64: data.map(|bytes| STANDARD.encode(bytes)),
            size: None,
            content_hash: None,
            offset: None,
            length: None,
        };
        let begin = || {
            code(registry.begin(Target::Unpack, &unpack(Mode::Begin, None, None), &|| false))
                .unwrap()["append_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        // The staged file and the table's own tally of it, by id.
        let staged = |registry: &AppendRegistry, id: &str| {
            let table = registry.entries.lock().unwrap();
            let entry = table.get(id).unwrap();
            (entry.temp.clone(), entry.size, entry.file.metadata().unwrap().len())
        };
        // A valid `directory-v1` package whose whole is exactly `whole`
        // bytes: one regular file member whose content is padded to the
        // length. The member's path stays short, as the format requires.
        let package_of = |whole: usize| {
            const LABEL: &[u8] = b"note";
            let content_len = whole - asset::MAGIC.len() - asset::MEMBER_HEADER_BYTES - LABEL.len();
            let mut package = asset::MAGIC.to_vec();
            package.push(asset::KIND_FILE);
            package.extend_from_slice(&0u16.to_le_bytes());
            package.extend_from_slice(&(LABEL.len() as u32).to_le_bytes());
            package.extend_from_slice(LABEL);
            package.extend_from_slice(&(content_len as u64).to_le_bytes());
            package.extend(std::iter::repeat_n(b'n', content_len));
            assert_eq!(package.len(), whole);
            package
        };
        let limit = asset::ARCHIVE_BYTES;
        assert_eq!(limit, MAX_FILE_WRITE_BYTES, "the segmented path shares the ordinary path's limit");

        // One byte under the limit, then a two-byte chunk: the whole would be
        // one byte past it, so the chunk is refused and nothing is written.
        let refused = begin();
        let (temp, _, _) = staged(&registry, &refused);
        let first = package_of(limit - 1);
        let accepted = code(registry.append(Target::Unpack, &unpack(Mode::Append, Some(&refused), Some(&first)))).unwrap();
        assert_eq!(accepted["size"], (limit - 1) as u64);
        let (before_temp, before_size, before_len) = staged(&registry, &refused);
        let over = registry.append(Target::Unpack, &unpack(Mode::Append, Some(&refused), Some(b"xy")));
        let fault = match over {
            Err(fault) => fault,
            Ok(value) => panic!("a chunk past the archive limit was accepted: {value}"),
        };
        assert_eq!(fault.error.code, "RESOURCE_EXHAUSTED");
        assert!(fault.rejected, "a refused chunk is known not to have executed");
        let (after_temp, after_size, after_len) = staged(&registry, &refused);
        assert_eq!((after_temp, after_size, after_len), (before_temp, before_size, before_len), "a refused chunk changes nothing");
        assert_eq!(after_len, (limit - 1) as u64);
        // The entry is still open: what is already there commits and publishes
        // under its own declaration, exactly as if the refused chunk never came.
        let declared = format!("{:x}", Sha256::digest(&first));
        let committed = code(registry.commit(
            Target::Unpack,
            &ModeParams { size: Some((limit - 1) as u64), content_hash: Some(declared), ..unpack(Mode::Commit, Some(&refused), None) },
            &|| false,
        ))
        .unwrap();
        assert!(committed["path"].as_str().unwrap().ends_with("copy"), "{committed}");
        assert!(!temp.exists(), "a committed unpack leaves no staged file");
        assert!(registry.live_temporaries().is_empty(), "a committed unpack leaves no entry");

        // Exactly the limit passes: one chunk to the limit, and the staged
        // whole is what the caller declared.
        let exact = begin();
        let whole = package_of(limit);
        let accepted = code(registry.append(Target::Unpack, &unpack(Mode::Append, Some(&exact), Some(&whole)))).unwrap();
        assert_eq!(accepted["size"], limit as u64);
        assert_eq!(staged(&registry, &exact).2, limit as u64);
        // One more byte is refused, with the entry left at the limit.
        let over = match registry.append(Target::Unpack, &unpack(Mode::Append, Some(&exact), Some(b"z"))) {
            Err(fault) => fault.error.code,
            Ok(value) => panic!("a byte past the archive limit was accepted: {value}"),
        };
        assert_eq!(over, "RESOURCE_EXHAUSTED");
        assert_eq!(staged(&registry, &exact).2, limit as u64);
        assert_eq!(code(registry.abort(Target::Unpack, &unpack(Mode::Abort, Some(&exact), None))).unwrap(), json!({"aborted": true}));

        // The limit is the package's, not the frame's: a `file.write` past it
        // in two chunks is accepted, because its `commit` publishes by rename
        // and never reads the whole back. A chunk past the frame cap is still
        // refused, on either primitive.
        let write = |mode, append_id: Option<&str>, data: Option<&[u8]>| ModeParams {
            root: root.to_str().unwrap().to_owned(),
            path: Some("whole.bin".to_owned()),
            name: None,
            mode,
            append_id: append_id.map(str::to_owned),
            data_b64: data.map(|bytes| STANDARD.encode(bytes)),
            size: None,
            content_hash: None,
            offset: None,
            length: None,
        };
        let written = code(registry.begin(Target::Write, &write(Mode::Begin, None, None), &|| false)).unwrap()
            ["append_id"].as_str().unwrap().to_owned();
        let half = vec![0u8; MAX_FILE_WRITE_BYTES / 2 + 1];
        code(registry.append(Target::Write, &write(Mode::Append, Some(&written), Some(&half)))).unwrap();
        let tallied = code(registry.append(Target::Write, &write(Mode::Append, Some(&written), Some(&half)))).unwrap();
        assert_eq!(tallied["size"], (MAX_FILE_WRITE_BYTES + 2) as u64);
        let oversized = vec![0u8; MAX_FILE_WRITE_BYTES + 1];
        assert_eq!(
            code(registry.append(Target::Write, &write(Mode::Append, Some(&written), Some(&oversized)))),
            Err("RESOURCE_EXHAUSTED".to_owned())
        );
    }
}
