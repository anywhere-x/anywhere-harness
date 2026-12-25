//! Range reads through the crate's public `read_range`: the shapes a bounded
//! reader must handle without reading the whole file. These are the Rust
//! Device's own answers to the question the retired Node Local binding
//! answered with `fs.readFile` guards: an empty file, EOF, a directory and a
//! sparse file far larger than any single response. `work_files.rs` covers
//! the ordinary range; this file pins the edges and the exact error kinds.

use anywhere_device_executor::read_range;
use std::fs;
use std::io;

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn range_reads_answer_empty_eof_and_partial_ranges_with_the_requested_bytes_only() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let small = root.join("small");
    fs::write(&small, b"0123456789").unwrap();
    let range = |offset: u64, length: u64| read_range(&small, offset, length).unwrap();
    assert_eq!(range(3, 4), b"3456");
    assert_eq!(range(10, 4), b"");
    assert_eq!(range(99, 4), b"");
    assert_eq!(range(0, 0), b"");
    // A length that runs past EOF is clipped, never an error.
    assert_eq!(range(8, 64), b"89");

    let empty = root.join("empty");
    fs::write(&empty, b"").unwrap();
    assert_eq!(read_range(&empty, 0, 1024).unwrap(), b"");
    assert_eq!(read_range(&empty, 0, 0).unwrap(), b"");
}

#[test]
fn range_reads_refuse_a_directory_by_kind_with_invalid_input() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    // `open_regular_file` checks the metadata before opening, so a directory
    // is refused by kind and nothing is read from it. The Local binding maps
    // this kind to NOT_A_FILE (`files::read_error`), pinned in
    // `local_ipc::files::tests`.
    let error = read_range(&root, 0, 16_u64).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "the device path must refer to a regular file"
    );
}

#[cfg(unix)]
#[test]
fn range_reads_serve_a_one_gib_sparse_file_from_head_middle_and_tail() {
    use std::os::unix::fs::FileExt;

    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let sparse = root.join("sparse.bin");
    {
        let file = fs::File::create(&sparse).unwrap();
        file.set_len(GIB).unwrap();
    }
    assert_eq!(fs::metadata(&sparse).unwrap().len(), GIB);
    // Sparse on disk: the allocated size is a few blocks, not a gibibyte.
    // (`blocks` counts 512-byte units on both macOS and Linux.)
    {
        use std::os::unix::fs::MetadataExt;
        let allocated = fs::metadata(&sparse).unwrap().blocks() * 512;
        assert!(
            allocated < 1024 * 1024,
            "sparse file allocated {allocated} bytes"
        );
    }
    // Write the head and the tail so each range has a witness byte.
    let file = fs::OpenOptions::new().write(true).open(&sparse).unwrap();
    file.write_all_at(b"HEAD", 0).unwrap();
    file.write_all_at(b"TAIL", GIB - 4).unwrap();
    drop(file);

    assert_eq!(read_range(&sparse, 0, 4).unwrap(), b"HEAD");
    assert_eq!(read_range(&sparse, GIB - 4, 64).unwrap(), b"TAIL");
    // The hole reads as zeros, and only the requested slice is returned.
    let middle = read_range(&sparse, GIB / 2, 64).unwrap();
    assert_eq!(middle.len(), 64);
    assert!(middle.iter().all(|byte| *byte == 0));
    // Exactly at EOF: nothing. Past EOF by a wide margin: nothing, not an error.
    assert_eq!(read_range(&sparse, GIB, 64).unwrap(), b"");
    assert_eq!(read_range(&sparse, GIB + 4096, 64).unwrap(), b"");
    // The byte before the tail is still a zero.
    assert_eq!(read_range(&sparse, GIB - 5, 1).unwrap(), b"\0");
}
