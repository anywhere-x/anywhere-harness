//! CF-27: stdout/stderr with an optional, per-node file mirror.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Mutex,
};

pub(crate) struct ProcessLog(Mutex<Option<File>>);

impl ProcessLog {
    pub(crate) fn open(directory: Option<&Path>, node_id: &str) -> Result<Self, &'static str> {
        let Some(directory) = directory else {
            return Ok(Self(Mutex::new(None)));
        };
        if !directory.is_absolute()
            || node_id.len() != 34
            || !node_id.strip_prefix("n-").is_some_and(|id| id.bytes().all(|byte| byte.is_ascii_hexdigit()))
        {
            return Err("invalid process logging location");
        }
        let unavailable = "cannot initialize process logging";
        fs::create_dir_all(directory).map_err(|_| unavailable)?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(directory.join(format!("engine-{node_id}.log")))
            .map_err(|_| unavailable)?;
        Ok(Self(Mutex::new(Some(file))))
    }

    pub(crate) fn announcement(&self, line: &str) -> io::Result<()> {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{line}")?;
        stdout.flush()?;
        self.mirror(line);
        Ok(())
    }

    pub(crate) fn mirror(&self, line: &str) {
        let mut mirror = self.0.lock().expect("process log lock");
        if let Some(file) = &mut *mirror
            && writeln!(file, "{line}").and_then(|()| file.flush()).is_err()
        {
            mirror.take();
            let _ = writeln!(io::stderr().lock(), "Engine file logging stopped after an I/O error");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // @scenario optional-log-directory@3c287c2f537ff8e0
    #[test]
    fn open_is_opt_in_and_each_node_owns_one_private_file() {
        let directory = tempfile::tempdir().unwrap();
        let log_path = directory.path().join("logs");
        let first = "n-00000000000000000000000000000001";
        let second = "n-00000000000000000000000000000002";
        ProcessLog::open(None, first).unwrap().mirror("stream only");
        assert!(!log_path.exists());
        let a = ProcessLog::open(Some(&log_path), first).unwrap();
        let b = ProcessLog::open(Some(&log_path), second).unwrap();
        assert!(ProcessLog::open(Some(&log_path), first).is_err());
        a.mirror("first node");
        b.mirror("second node");
        drop(a);
        drop(b);
        assert_eq!(fs::read_to_string(log_path.join(format!("engine-{first}.log"))).unwrap(), "first node\n");
        let second_path = log_path.join(format!("engine-{second}.log"));
        assert_eq!(fs::read_to_string(&second_path).unwrap(), "second node\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&second_path).unwrap().permissions().mode() & 0o077, 0);
        }
    }
}
