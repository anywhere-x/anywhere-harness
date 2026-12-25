use anywhere_device_job_windows as job;

use super::{Selected, WindowsShell, open_terminal, select};
    use std::io::Read;
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    /// How long a reply that should be prompt gets.
    const PROMPT: Duration = Duration::from_secs(30);
    /// How long `terminate`/`close` gets to confirm the tree is gone.
    const LIMIT: Duration = Duration::from_secs(15);

    /// The interpreter DV-21 selects on this host. A host with no usable
    /// PowerShell fails the test with that reason: there is no fallback.
    fn selected() -> Selected {
        select().expect("no usable PowerShell on this host; DV-21 has no fallback")
    }

    /// A temporary directory, removed on drop.
    struct Fixture(std::path::PathBuf);

    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "anywhere-terminal-start-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or_default()
            ));
            std::fs::create_dir_all(&path).expect("fixture directory");
            Self(std::fs::canonicalize(&path).expect("canonical fixture"))
        }
        fn cwd(&self) -> String {
            self.0.to_str().expect("UTF-8 fixture path").to_owned()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A `terminal.open` frame in `cwd` with the given members appended.
    fn frame(cwd: &str, extra: &str) -> Box<serde_json::value::RawValue> {
        serde_json::from_str(&format!(
            r#"{{"root":"C:\\","cwd":{},"cols":120,"rows":40,"policy":{{"apply_sandbox":false,"outside_sandbox":false}}{}}}"#,
            serde_json::to_string(cwd).expect("cwd"),
            extra,
        ))
        .expect("a well-formed frame")
    }

    /// Accumulated output, shared between the reader thread and the test.
    struct Sink {
        data: Mutex<Vec<u8>>,
        changed: Condvar,
    }

    impl Sink {
        /// Drain `output` into a new sink on its own thread and return the
        /// sink. Draining is not optional: `Terminal::close` blocks while the
        /// output pipe is full.
        fn draining(mut output: std::fs::File) -> Arc<Self> {
            let sink = Arc::new(Self { data: Mutex::new(Vec::new()), changed: Condvar::new() });
            let writer = Arc::clone(&sink);
            std::thread::spawn(move || {
                let mut buffer = [0u8; 8192];
                loop {
                    match output.read(&mut buffer) {
                        Ok(0) | Err(_) => break,
                        Ok(count) => {
                            writer.data.lock().unwrap().extend_from_slice(&buffer[..count]);
                            writer.changed.notify_all();
                        }
                    }
                }
            });
            sink
        }

        /// Wait until `predicate` holds on the bytes so far, or `limit` passes.
        fn wait(&self, limit: Duration, predicate: impl Fn(&[u8]) -> bool) -> bool {
            let deadline = Instant::now() + limit;
            let mut data = self.data.lock().unwrap();
            loop {
                if predicate(&data) {
                    return true;
                }
                let now = Instant::now();
                if now >= deadline {
                    return false;
                }
                let (guard, _) = self
                    .changed
                    .wait_timeout(data, (deadline - now).min(Duration::from_millis(200)))
                    .unwrap();
                data = guard;
            }
        }

        fn text(&self) -> String {
            String::from_utf8_lossy(&self.data.lock().unwrap()).into_owned()
        }
    }

    /// Poll until the leader has exited, or `limit` passes.
    fn wait_exit(terminal: &job::Terminal, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        while !terminal.leader_exited() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        terminal.leader_exited()
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        needle.is_empty() || haystack.windows(needle.len()).any(|window| window == needle)
    }

    /// N4 — the tree is owned before any caller code runs. `open_terminal`
    /// hands back a terminal that is already enrolled, and the client, asked
    /// from inside, reports that it is in a Job: the explicit command calls
    /// `IsProcessInJob` on itself and exits 0 only if the answer is yes.
    ///
    /// @proves DV-07, DV-11
    #[test]
    fn the_client_runs_inside_an_enrolled_job() {
        let fixture = Fixture::new();
        let command = r#"
$sig = '[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError=true)] public static extern bool IsProcessInJob(System.IntPtr process, System.IntPtr job, out bool result);'
Add-Type -Namespace Anywhere -Name JobProbe -MemberDefinition $sig | Out-Null
$inJob = $false
$ok = [Anywhere.JobProbe]::IsProcessInJob([System.Diagnostics.Process]::GetCurrentProcess().Handle, [System.IntPtr]::Zero, [ref]$inJob)
Write-Output ("resp=in-job:{0} ok:{1}" -f $inJob, $ok)
if ($ok -and $inJob) { exit 0 } else { exit 3 }
"#;
        let raw = frame(
            &fixture.cwd(),
            &format!(r#","command":{}"#, serde_json::to_string(command).expect("command")),
        );
        let opened = open_terminal(&selected(), false, &raw, &WindowsShell::ceiling(), &|| Ok(()), &|| false)
            .unwrap_or_else(|fault| panic!("the terminal must open: {:?}", fault.code_and_detail()));
        let mut terminal = opened.terminal;
        assert!(terminal.is_enrolled(), "open_terminal must hand back an enrolled terminal");
        assert_eq!(terminal.size(), (120, 40));
        let sink = Sink::draining(opened.output);
        assert!(
            sink.wait(PROMPT, |data| contains(data, b"resp=in-job:True ok:True")),
            "the client did not report itself in a Job: {:?}",
            sink.text()
        );
        assert!(wait_exit(&terminal, PROMPT), "the client did not exit after reporting");
        assert_eq!(terminal.exit_code(), Some(0), "the client saw itself outside the Job");
        terminal.close(LIMIT).expect("close after exit");
        assert!(terminal.tree_gone().unwrap(), "the Job still holds a process after close");
    }

    /// N1 — a login terminal stays running and reads stdin: typed input is
    /// answered by output, which proves the shell is at a prompt and alive,
    /// and that `-NoExit` kept it there.
    #[test]
    fn a_login_terminal_stays_at_a_prompt_and_reads_input() {
        let fixture = Fixture::new();
        let raw = frame(&fixture.cwd(), "");
        let opened = open_terminal(&selected(), false, &raw, &WindowsShell::ceiling(), &|| Ok(()), &|| false)
            .unwrap_or_else(|fault| panic!("the terminal must open: {:?}", fault.code_and_detail()));
        let mut terminal = opened.terminal;
        let sink = Sink::draining(opened.output);
        let expected = super::powershell_directory(&fixture.0).unwrap_or_else(|_| panic!("DOS working directory"));
        assert!(sink.wait(PROMPT, |data| contains(data, format!("PS {expected}>").as_bytes())),
            "PowerShell did not show the normal path: {:?}", sink.text());
        assert!(!sink.text().contains("Microsoft.PowerShell.Core\\FileSystem::"));
        // A console returns a line on CR, not LF. `write` reports how far the
        // line got; only `Complete` means the whole line is in the input
        // pipe, so a `Partial` or `Blocked` must fail here rather than pass
        // as a delivered line.
        assert_eq!(
            terminal.write(b"Write-Output 'resp=alive'\r").expect("write to the pseudoconsole"),
            job::conpty::Written::Complete,
            "the typed line was not delivered whole"
        );
        assert!(
            sink.wait(PROMPT, |data| contains(data, b"resp=alive")),
            "the login shell did not run typed input: {:?}",
            sink.text()
        );
        assert!(!terminal.leader_exited(), "a login terminal must not exit on its own");
        terminal.close(LIMIT).expect("close an idle login shell");
        assert!(terminal.tree_gone().unwrap(), "the login shell outlived its pseudoconsole");
    }
