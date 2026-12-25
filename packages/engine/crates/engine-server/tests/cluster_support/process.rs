use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{Arc, Mutex, mpsc::sync_channel},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use super::{POLL, http, wait};

const SANDBOX: &str = "/usr/bin/sandbox-exec";
const DENY_WRITES: &str = "(version 1) (allow default) (deny file-write*)";
const CHILD_BUDGET: Duration = Duration::from_secs(30);
const CONFIG: &str = "deployment.json";

fn sandbox() -> Command {
    let mut command = Command::new(SANDBOX);
    command.args(["-p", DENY_WRITES]);
    command
}

pub(super) fn red_probe(root: &Path) {
    const PROBE: &str = r#"
      ARGV.each_with_index do |path, i|
        flags = File::WRONLY | (i == 0 ? File::APPEND : File::CREAT | File::EXCL)
        begin
          File.open(path, flags, 0600) { |f| f.write('probe') }
          puts 'writable'
        rescue Errno::EPERM
          puts 'EPERM'
        end
      end
    "#;
    let cwd = root.join("red-probe");
    fs::create_dir(&cwd).unwrap();
    let existing = cwd.join(CONFIG);
    let new_local = cwd.join("should-not-exist");
    let outside = tempfile::tempdir_in("/tmp").unwrap();
    let new_outside = outside.path().join("should-not-exist");
    fs::write(&existing, "parent").unwrap();
    let run = |command: &mut Command| {
        let output = command
            .args(["-e", PROBE])
            .args([&existing, &new_local, &new_outside])
            .env_clear()
            .current_dir(&cwd)
            .output()
            .expect("execute filesystem write probe");
        assert!(
            output.status.success(),
            "filesystem write probe did not run to completion"
        );
        String::from_utf8(output.stdout).expect("fixed probe status lines")
    };
    assert_eq!(
        run(&mut Command::new("/usr/bin/ruby")),
        "writable\nwritable\nwritable\n"
    );
    assert_eq!(fs::read(&existing).unwrap(), b"parentprobe");
    for path in [&new_local, &new_outside] {
        assert_eq!(fs::read(path).unwrap(), b"probe");
        fs::remove_file(path).unwrap();
    }
    assert_eq!(run(sandbox().arg("/usr/bin/ruby")), "EPERM\nEPERM\nEPERM\n");
    assert_eq!(fs::read(&existing).unwrap(), b"parentprobe");
    assert!(!new_local.exists() && !new_outside.exists());
}

pub(super) struct Node {
    process: Process,
    directory: tempfile::TempDir,
    config: Vec<u8>,
    pub(super) address: SocketAddr,
}

impl Node {
    pub(super) fn start(root: &Path, config: &Value, values: &[(&str, &str)]) -> Self {
        let directory = tempfile::tempdir_in(root).unwrap();
        let path = directory.path().join(CONFIG);
        let config = serde_json::to_vec(config).unwrap();
        fs::write(&path, &config).unwrap();
        let (process, address) = Process::start(
            sandbox()
                .arg(env!("CARGO_BIN_EXE_anywhere-engine"))
                .arg("--config")
                .arg(path)
                .arg("--parent-control")
                .current_dir(directory.path())
                .env_clear()
                .envs(values.iter().copied()),
            "engine",
            "Engine started: http://",
        );
        Self {
            process,
            directory,
            config,
            address,
        }
    }

    pub(super) fn ready(&mut self, backend: &str) {
        wait("sandboxed engine readiness", CHILD_BUDGET, || {
            self.process.assert_running();
            let (status, body) = http::ready(self.address);
            if status != 200 {
                return None;
            }
            assert_eq!(body["ok"], true);
            for check in [
                "store",
                "configuration",
                "accepting",
                "patrol",
                "recovery",
                "realtime",
            ] {
                assert_eq!(body["checks"][check], true, "readiness check {check}");
            }
            assert_eq!(body["checks"].get("mode_guard"), Some(&Value::Null));
            assert_eq!(body["diagnostics"]["missing"], json!([]));
            assert!(body["diagnostics"]["patrol_rounds"].as_u64().unwrap() > 0);
            Some(())
        });
        let health = http::request(self.address, "GET", "/healthz", None, None, 200);
        assert_eq!(
            health,
            json!({ "ok": true, "store": "ok", "components": {"store": backend} })
        );
        self.assert_untouched();
    }

    pub(super) fn pid(&self) -> u32 {
        self.process.child.id()
    }

    pub(super) fn crash(mut self) {
        self.process.assert_running();
        self.process
            .child
            .kill()
            .expect("kill the isolated lease owner");
        let exit = self.process.exit();
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(exit.signal(), Some(9));
        }
        assert!(!exit.success());
        self.assert_untouched();
    }

    pub(super) fn stop(mut self) {
        self.process.assert_running();
        let mut control = self.process.child.stdin.take().unwrap();
        control
            .write_all(b"shutdown\n")
            .expect("send parent shutdown frame");
        assert!(
            self.process.exit().success(),
            "engine did not drain cleanly"
        );
        drop(control);
        self.assert_untouched();
    }

    #[cfg(unix)]
    #[allow(dead_code, reason = "only the cluster process test sends SIGTERM")]
    pub(super) fn terminate(mut self) {
        use rustix::process::{Pid, Signal, kill_process};
        use std::net::TcpStream;

        self.process.assert_running();
        let pid = Pid::from_child(&self.process.child);
        kill_process(pid, Signal::TERM).expect("signal the isolated engine node");
        wait("the terminating engine to close its listener", CHILD_BUDGET, || {
            match TcpStream::connect_timeout(&self.address, POLL) {
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => Some(()),
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => None,
                Ok(_) => None,
                Err(error) => panic!("unexpected engine listener error: {error}"),
            }
        });
        assert_eq!(
            self.process.exit().code(),
            Some(0),
            "SIGTERM must drain cleanly"
        );
        self.assert_untouched();
    }

    fn assert_untouched(&self) {
        let paths: Vec<_> = fs::read_dir(self.directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            paths,
            [CONFIG],
            "engine cwd changed under deny-write sandbox"
        );
        assert_eq!(
            fs::read(self.directory.path().join(CONFIG)).unwrap(),
            self.config
        );
    }
}

pub(super) struct Process {
    child: Child,
    stderr: Arc<Mutex<Vec<u8>>>,
    readers: Vec<JoinHandle<()>>,
    label: &'static str,
}

impl Process {
    pub(super) fn start(
        command: &mut Command,
        label: &'static str,
        prefix: &str,
    ) -> (Self, SocketAddr) {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("cannot start {label}: {error}"));
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let (send, announcement) = sync_channel(1);
        let stdout_thread = thread::spawn(move || {
            let mut line = String::new();
            if (&mut stdout).take(1024).read_line(&mut line).is_ok() && line.ends_with('\n') {
                let _ = send.send(line);
            }
            drop(send);
            let _ = io::copy(&mut stdout, &mut io::sink());
        });
        let mut pipe = child.stderr.take().unwrap();
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let captured = stderr.clone();
        let stderr_thread = thread::spawn(move || {
            let mut bytes = [0_u8; 1024];
            while let Ok(n) = pipe.read(&mut bytes) {
                if n == 0 {
                    break;
                }
                let mut seen = captured.lock().unwrap();
                let remaining = 4096 - seen.len();
                seen.extend_from_slice(&bytes[..n.min(remaining)]);
            }
        });
        let mut process = Self {
            child,
            stderr,
            readers: vec![stdout_thread, stderr_thread],
            label,
        };
        let line = announcement.recv_timeout(CHILD_BUDGET).unwrap_or_else(|_| {
            panic!(
                "{label} did not announce an address: status={:?}, diagnostic={}",
                process.child.try_wait().unwrap(),
                process.diagnostic()
            )
        });
        let address: SocketAddr = line
            .trim_end()
            .strip_prefix(prefix)
            .expect("process listener announcement")
            .parse()
            .expect("numeric listener address");
        assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(address.port(), 0);
        (process, address)
    }

    fn diagnostic(&self) -> &'static str {
        let stderr = self.stderr.lock().unwrap();
        // Keep only known startup categories. Never echo child output or the fixture environment.
        let text = String::from_utf8_lossy(&stderr);
        [
            "initialize PostgreSQL",
            "initialize MySQL",
            "Redis",
            "transport_key",
            "master_keys",
            "permission denied",
            "deployment guard",
            "initialize SQLite",
            "sandbox-exec:",
        ]
        .into_iter()
        .find(|category| text.contains(category))
        .unwrap_or("unknown")
    }

    fn assert_running(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "{} exited early ({})",
            self.label,
            self.diagnostic()
        );
    }

    fn exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + CHILD_BUDGET;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "{} did not exit ({})",
                self.label,
                self.diagnostic()
            );
            thread::park_timeout(POLL);
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}
