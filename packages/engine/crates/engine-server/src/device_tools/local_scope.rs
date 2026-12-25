//! The engine owns this authorization for Local calls.

use std::{collections::BTreeSet, path::PathBuf};

use crate::config::LocalRuntimeSettings;

use super::paths::{DeviceOs, contains};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PathAccess {
    Read,
    Scan,
    Write,
    WriteTree,
}

pub(super) struct HostScope {
    operations: BTreeSet<String>,
    read: Vec<Root>,
    write: Vec<Root>,
    denied: Vec<Root>,
}

pub(super) struct Root {
    pub(super) declared: String,
    pub(super) resolved: String,
}

impl HostScope {
    pub(super) fn new(settings: &LocalRuntimeSettings, os: DeviceOs) -> Option<Self> {
        fn roots(paths: &[PathBuf], os: DeviceOs) -> Option<Vec<Root>> {
            paths
                .iter()
                .map(|path| {
                    let declared = os.absolute(path.to_str()?)?;
                    Some(Root {
                        resolved: declared.clone(),
                        declared,
                    })
                })
                .collect()
        }
        Some(Self {
            operations: settings.operations.iter().cloned().collect(),
            read: roots(&settings.read_roots, os)?,
            write: roots(&settings.write_roots, os)?,
            denied: roots(&settings.deny_roots, os)?,
        })
    }

    pub(super) fn roots_mut(&mut self) -> impl Iterator<Item = &mut Root> {
        self.read
            .iter_mut()
            .chain(&mut self.write)
            .chain(&mut self.denied)
    }

    pub(super) fn permits(&self, operation: &str) -> bool {
        self.operations.contains(operation)
    }

    pub(super) fn permits_paths(&self, access: PathAccess) -> bool {
        !self.roots(access).is_empty()
    }

    pub(super) fn unrestricted_posix_files(&self, os: DeviceOs) -> bool {
        !matches!(os, DeviceOs::Windows)
            && self.denied.is_empty()
            && [&self.read, &self.write]
                .into_iter()
                .all(|roots| roots.iter().any(|root| root.resolved == "/"))
    }

    pub(super) fn permits_path(
        &self,
        os: DeviceOs,
        access: PathAccess,
        path: &str,
        resolved: bool,
    ) -> bool {
        let Some(path) = os.absolute(path) else {
            return false;
        };
        if self.denies_path(
            os,
            &path,
            matches!(access, PathAccess::Scan | PathAccess::WriteTree),
        ) {
            return false;
        }
        let path = comparison_path(os, &path, false);
        let inside = |root: &str| contains(&comparison_path(os, root, false), &path);
        self.roots(access)
            .iter()
            .any(|root| inside(&root.resolved) || !resolved && inside(&root.declared))
    }

    pub(super) fn denies_path(&self, os: DeviceOs, path: &str, subtree: bool) -> bool {
        let Some(path) = os.absolute(path) else {
            return true;
        };
        let path = comparison_path(os, &path, true);
        let blocked = |root: &str| {
            let root = comparison_path(os, root, true);
            contains(&root, &path) || subtree && contains(&path, &root)
        };
        self.denied
            .iter()
            .any(|root| blocked(&root.declared) || blocked(&root.resolved))
    }

    pub(super) fn has_denials(&self) -> bool {
        !self.denied.is_empty()
    }

    fn roots(&self, access: PathAccess) -> &[Root] {
        match access {
            PathAccess::Read | PathAccess::Scan => &self.read,
            PathAccess::Write | PathAccess::WriteTree => &self.write,
        }
    }
}

fn comparison_path(os: DeviceOs, path: &str, denial: bool) -> String {
    if matches!(os, DeviceOs::Windows) || denial && matches!(os, DeviceOs::Darwin) {
        path.to_lowercase()
    } else {
        path.to_owned()
    }
}
