use super::*;

// @scenario device-directory-permissions@d3001ddea074c760
#[test]
fn directory_snapshot_resolves_redirects_and_never_creates_missing_locations() {
    let fixture = tempfile::tempdir().unwrap();
    let redirected = fixture.path().join("Redirected Downloads");
    let configured = fixture.path().join("Downloads Alias");
    let missing = fixture.path().join("Missing Desktop");
    fs::create_dir(&redirected).unwrap();
    std::os::unix::fs::symlink(&redirected, &configured).unwrap();

    let snapshot = Snapshot::from_paths(BTreeMap::from([
        ("downloads", configured),
        ("desktop", missing.clone()),
        ("home", fixture.path().to_owned()),
    ]));
    let status = snapshot.statuses();
    let directories: BTreeMap<_, _> = snapshot.into_paths().collect();
    assert_eq!(status.len(), DIRECTORY_NAMES.len());
    assert_eq!(status["downloads"], "available");
    assert_eq!(
        directories["downloads"].as_deref(),
        redirected.canonicalize().unwrap().to_str()
    );
    assert_eq!(status["desktop"], "missing");
    assert_eq!(directories["desktop"], None);
    assert_eq!(status["documents"], "unsupported");
    assert_eq!(directories["documents"], None);
    assert!(!missing.exists());
}
