//! DV-09, DV-11, DV-41: native restricted-token preparation and launch.

#![allow(unsafe_code)]

use std::{
    ffi::c_void,
    fmt::Write as _,
    io,
    mem::size_of,
    os::windows::ffi::OsStrExt,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::Path,
    ptr::{null, null_mut},
};

use windows_sys::Win32::{
    Foundation::{ERROR_INSUFFICIENT_BUFFER, HANDLE, LocalFree},
    Security::{
        ACL,
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            ConvertStringSidToSidW, EXPLICIT_ACCESS_W, GRANT_ACCESS, SDDL_REVISION_1,
            SetEntriesInAclW, TRUSTEE_IS_SID, TRUSTEE_W,
        },
        CreateRestrictedToken,
        Cryptography::{BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom},
        DISABLE_MAX_PRIVILEGE, GetLengthSid, GetTokenInformation, PSID, SECURITY_ATTRIBUTES,
        SID_AND_ATTRIBUTES, SetTokenInformation, TOKEN_ADJUST_DEFAULT, TOKEN_ASSIGN_PRIMARY,
        TOKEN_DEFAULT_DACL, TOKEN_DUPLICATE, TOKEN_GROUPS, TOKEN_INFORMATION_CLASS,
        TOKEN_MANDATORY_LABEL, TOKEN_QUERY, TOKEN_USER, TokenDefaultDacl, TokenIntegrityLevel,
        TokenGroups, TokenLogonSid, TokenUser, WRITE_RESTRICTED,
    },
    Storage::FileSystem::CreateDirectoryW,
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

use crate::job::{LaunchError, last_error};

/// The process receives a restricted token, never an adjusted host token.
pub(super) struct Token(OwnedHandle);

impl Token {
    pub(super) fn new(roots: &[&Sid]) -> Result<Self, LaunchError> {
        let mut parent = null_mut();
        // SAFETY: the pseudo-handle identifies this process and `parent` is a writable HANDLE.
        let ok = unsafe {
            OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_QUERY | TOKEN_DUPLICATE | TOKEN_ADJUST_DEFAULT | TOKEN_ASSIGN_PRIMARY,
                &mut parent,
            )
        };
        check(ok, "sandbox_open_process_token")?;
        // SAFETY: the successful call transferred ownership of a real token handle.
        let parent = unsafe { OwnedHandle::from_raw_handle(parent) };
        let logon = query(parent.as_raw_handle(), TokenLogonSid)?;
        // SAFETY: query returned aligned storage with space for the TOKEN_GROUPS header.
        let groups = unsafe { &*logon.as_ptr().cast::<TOKEN_GROUPS>() };
        if groups.GroupCount != 1 || groups.Groups[0].Sid.is_null() {
            return Err(LaunchError::at("sandbox_logon_sid", 0));
        }
        let world = Sid::parse("S-1-1-0")?;
        let creation = creation_sid()?;
        let restricting: Vec<_> = [groups.Groups[0].Sid, world.raw(), creation.raw()]
            .into_iter()
            .chain(roots.iter().map(|sid| sid.raw()))
            .map(|sid| SID_AND_ATTRIBUTES {
                Sid: sid,
                Attributes: 0,
            })
            .collect();
        let count = u32::try_from(restricting.len())
            .map_err(|_| LaunchError::at("sandbox_restricting_sid_count", 0))?;
        let mut restricted = null_mut();
        // SAFETY: all SID owners (query buffer, local SIDs and roots) outlive the call.
        let ok = unsafe {
            CreateRestrictedToken(
                parent.as_raw_handle(),
                WRITE_RESTRICTED | DISABLE_MAX_PRIVILEGE,
                0,
                null(),
                0,
                null(),
                count,
                restricting.as_ptr(),
                &mut restricted,
            )
        };
        check(ok, "sandbox_create_restricted_token")?;
        // SAFETY: the successful call transferred ownership of a distinct token handle.
        let token = Self(unsafe { OwnedHandle::from_raw_handle(restricted) });
        set_low_integrity(token.raw())?;
        set_creation_dacl(token.raw(), &creation)?;
        Ok(token)
    }

    pub(super) fn raw(&self) -> HANDLE {
        self.0.as_raw_handle()
    }
}

/// Memory owned by an API that allocates with LocalAlloc.
pub(super) struct Local(*mut c_void);

impl Local {
    pub(super) fn new(ptr: *mut c_void) -> Self {
        Self(ptr)
    }
    pub(super) fn raw(&self) -> *mut c_void {
        self.0
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        // SAFETY: the pointer is owned by this value and came from a LocalAlloc API.
        if !self.0.is_null() {
            unsafe { LocalFree(self.0) };
        }
    }
}

pub(super) struct Sid(Local);

impl Sid {
    pub(super) fn parse(text: &str) -> Result<Self, LaunchError> {
        let wide: Vec<u16> = text.encode_utf16().chain([0]).collect();
        let mut sid = null_mut();
        // SAFETY: `wide` is NUL terminated and `sid` is a writable PSID out-pointer.
        check(
            unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut sid) },
            "sandbox_parse_sid",
        )?;
        Ok(Self(Local(sid)))
    }

    pub(super) fn raw(&self) -> PSID {
        self.0.0
    }
}

fn check(ok: i32, step: &'static str) -> Result<(), LaunchError> {
    if ok != 0 {
        Ok(())
    } else {
        Err(LaunchError::at(step, last_error()))
    }
}

pub(super) fn query(token: HANDLE, class: TOKEN_INFORMATION_CLASS) -> Result<Vec<usize>, LaunchError> {
    let mut bytes = 0;
    // SAFETY: the zero-length query asks only for the size of the token field.
    let ok = unsafe { GetTokenInformation(token, class, null_mut(), 0, &mut bytes) };
    let code = last_error();
    let minimum = match class {
        k if k == TokenLogonSid || k == TokenGroups => size_of::<TOKEN_GROUPS>(),
        k if k == TokenDefaultDacl => size_of::<TOKEN_DEFAULT_DACL>(),
        k if k == TokenUser => size_of::<TOKEN_USER>(),
        _ => return Err(LaunchError::at("sandbox_unknown_token_field", 0)),
    };
    if ok != 0 || code != ERROR_INSUFFICIENT_BUFFER || (bytes as usize) < minimum {
        return Err(LaunchError::at("sandbox_query_token_size", code));
    }
    let mut buffer = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
    // SAFETY: the aligned buffer is at least `bytes` long and only returned after success.
    check(
        unsafe { GetTokenInformation(token, class, buffer.as_mut_ptr().cast(), bytes, &mut bytes) },
        "sandbox_query_token",
    )?;
    Ok(buffer)
}

fn creation_sid() -> Result<Sid, LaunchError> {
    let mut random = [0u8; 32];
    // SAFETY: Windows fills the given buffer from its system RNG, without an algorithm handle.
    let status = unsafe {
        BCryptGenRandom(
            null_mut(),
            random.as_mut_ptr(),
            32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status < 0 {
        return Err(LaunchError::at("sandbox_creation_sid_rng", status as u32));
    }
    // Nine subauthorities, disjoint from the eight used for root identities.
    let mut text = String::from("S-1-4-1");
    for bytes in random.chunks_exact(4) {
        write!(text, "-{}", u32::from_le_bytes(bytes.try_into().unwrap())).unwrap();
    }
    Sid::parse(&text)
}

fn set_low_integrity(token: HANDLE) -> Result<(), LaunchError> {
    let low = Sid::parse("S-1-16-4096")?;
    let header = size_of::<TOKEN_MANDATORY_LABEL>();
    // SAFETY: low is a valid SID owned through this call.
    let length = unsafe { GetLengthSid(low.raw()) } as usize;
    let total = header + length;
    let mut buffer = vec![0usize; total.div_ceil(size_of::<usize>())];
    let bytes = buffer.as_mut_ptr().cast::<u8>();
    // SAFETY: buffer is pointer-aligned and large enough for a label header
    // followed by the SID. Windows consumes both during SetTokenInformation.
    let ok = unsafe {
        let destination = bytes.add(header);
        std::ptr::copy_nonoverlapping(low.raw().cast::<u8>(), destination, length);
        bytes
            .cast::<TOKEN_MANDATORY_LABEL>()
            .write(TOKEN_MANDATORY_LABEL {
                Label: SID_AND_ATTRIBUTES {
                    Sid: destination.cast(),
                    Attributes: 0x20,
                }, // SE_GROUP_INTEGRITY
            });
        SetTokenInformation(token, TokenIntegrityLevel, bytes.cast(), total as u32)
    };
    check(ok, "sandbox_set_low_integrity")
}

fn set_creation_dacl(token: HANDLE, creation: &Sid) -> Result<(), LaunchError> {
    let default = query(token, TokenDefaultDacl)?;
    // SAFETY: the query filled an aligned TOKEN_DEFAULT_DACL.
    let dacl = unsafe { (*default.as_ptr().cast::<TOKEN_DEFAULT_DACL>()).DefaultDacl };
    if dacl.is_null() {
        return Err(LaunchError::at("sandbox_null_default_dacl", 0));
    }
    let entry = EXPLICIT_ACCESS_W {
        // Ordinary object read/write/execute, DELETE, READ_CONTROL and SYNCHRONIZE.
        // No WRITE_DAC or WRITE_OWNER, and this SID never grants directory access.
        grfAccessPermissions: 0xE013_0000,
        grfAccessMode: GRANT_ACCESS,
        grfInheritance: 0,
        Trustee: TRUSTEE_W {
            TrusteeForm: TRUSTEE_IS_SID,
            ptstrName: creation.raw().cast(),
            ..Default::default()
        },
    };
    let mut acl: *mut ACL = null_mut();
    // SAFETY: both ACL sources are valid and ACL output lives in a fresh LocalAlloc block.
    let code = unsafe { SetEntriesInAclW(1, &entry, dacl, &mut acl) };
    if code != 0 {
        return Err(LaunchError::at("sandbox_merge_default_dacl", code));
    }
    let owned = Local(acl.cast());
    let new_default = TOKEN_DEFAULT_DACL {
        DefaultDacl: owned.0.cast(),
    };
    // SAFETY: the ACL and the structure naming it are both live for the call.
    let ok = unsafe {
        SetTokenInformation(
            token,
            TokenDefaultDacl,
            (&raw const new_default).cast(),
            size_of::<TOKEN_DEFAULT_DACL>() as u32,
        )
    };
    check(ok, "sandbox_set_default_dacl")
}
/// Create a directory with a protected DACL atomically. Inheriting the temp
/// parent's DACL would expose commands to that parent's OWNER RIGHTS rules.
pub(super) fn private_descriptor() -> io::Result<Local> {
    private_descriptor_with_label("")
}

pub(super) fn private_descriptor_for_secret() -> io::Result<Local> {
    private_descriptor_with_label("S:(ML;;NRNW;;;ME)")
}

fn private_descriptor_with_label(label: &str) -> io::Result<Local> {
    let mut parent = null_mut();
    // SAFETY: this process's pseudo-handle and the out-pointer are valid.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut parent) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call owns the returned token handle.
    let parent = unsafe { OwnedHandle::from_raw_handle(parent) };
    let user = query(parent.as_raw_handle(), TokenUser).map_err(io::Error::other)?;
    // SAFETY: the size-checked, aligned token user buffer holds a live SID.
    let sid = unsafe { (*user.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    let mut text = null_mut();
    // SAFETY: SID and the output pointer remain live during conversion.
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let sid_text = Local::new(text.cast());
    let descriptor = "D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;";
    let mut sddl: Vec<u16> = descriptor.encode_utf16().collect();
    // SAFETY: ConvertSidToStringSidW returns a NUL-terminated UTF-16 string.
    let sid_units = unsafe { (0..).map(|n| *text.add(n)).take_while(|unit| *unit != 0) };
    sddl.extend(sid_units);
    sddl.push(b')' as u16);
    sddl.extend(label.encode_utf16());
    sddl.push(0);
    drop(sid_text);
    let mut descriptor = null_mut();
    // SAFETY: SDDL is NUL terminated; the resulting pointer is owned through LocalFree.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(Local::new(descriptor))
}

pub fn create_private_directory(path: &Path) -> io::Result<()> {
    let descriptor = private_descriptor()?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.raw(),
        bInheritHandle: 0,
    };
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if !path.is_absolute() || name.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Invalid private temporary directory",
        ));
    }
    name.push(0);
    // SAFETY: the path and security descriptor live for the whole call.
    if unsafe { CreateDirectoryW(name.as_ptr(), &attributes) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        io::Read,
        path::PathBuf,
        sync::mpsc,
        time::{Duration, Instant},
    };

    use crate::job::{PreparedSandbox, Program, Tree, launch};

    fn output(tree: &Tree, mut stdout: impl Read + Send + 'static) -> (u32, Vec<u8>) {
        let deadline = Instant::now() + Duration::from_secs(15);
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let result = stdout.read_to_end(&mut bytes).map(|_| bytes);
            let _ = sender.send(result);
        });
        let bytes = receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| {
                tree.terminate(Duration::from_secs(5)).unwrap();
                panic!("test command did not close its output: {error}");
            })
            .unwrap();
        loop {
            if tree.leader_exited() {
                return (tree.exit_code().unwrap(), bytes);
            }
            if Instant::now() >= deadline {
                tree.terminate(Duration::from_secs(5)).unwrap();
                panic!("test command closed its output but did not exit");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    // @scenario windows-sandbox-launch@08b52f5c23f39fb6
    fn an_empty_write_scope_preserves_reads_but_cannot_create_a_file() {
        let directory =
            std::env::temp_dir().join(format!("anywhere-token-test-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for entry in ["sentinel.txt", "target.txt"] {
                    let _ = std::fs::remove_file(self.0.join(entry));
                }
                let _ = std::fs::remove_dir(&self.0);
            }
        }
        let directory = Cleanup(directory);
        std::fs::write(directory.0.join("sentinel.txt"), "anywhere-readable\r\n").unwrap();
        let system = std::env::var("SystemRoot").unwrap();
        let cmd = PathBuf::from(&system).join(r"System32\cmd.exe");
        let program = Program {
            program: &cmd,
            arguments: vec![
                "cmd.exe".into(),
                "/d".into(),
                "/c".into(),
                "type sentinel.txt & echo write-attempt>target.txt".into(),
            ],
            directory: &directory.0,
            environment: vec![("SYSTEMROOT".into(), system)],
        };
        // Same program/fixtures with the host token: prove the directory really
        // is writable and the command can produce the effect we are denying.
        let control = launch(&program).unwrap();
        let (status, bytes) = output(&control.tree, control.output);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&bytes));
        assert!(directory.0.join("target.txt").is_file());
        std::fs::remove_file(directory.0.join("target.txt")).unwrap();

        let token = PreparedSandbox::prepare(&[], &[]).unwrap();
        let restricted = token.launch(&program).unwrap();
        let (status, bytes) = output(&restricted.tree, restricted.output);
        let stdout = String::from_utf8_lossy(&bytes);
        assert!(
            stdout.contains("anywhere-readable"),
            "status=0x{status:08x} {stdout:?}"
        );
        assert_ne!(
            status, 0,
            "restricted create unexpectedly succeeded: {stdout:?}"
        );
        assert!(!directory.0.join("target.txt").exists());
        assert_eq!(
            std::fs::read(directory.0.join("sentinel.txt")).unwrap(),
            b"anywhere-readable\r\n"
        );
    }

    // The command checks the actual NTFS boundary, not the contents of the token.
    #[test]
    // @scenario windows-private-temporary@9543daf7431469b1
    fn a_later_command_does_not_inherit_a_previously_granted_root() {
        let directory =
            std::env::temp_dir().join(format!("anywhere-token-roots-{}", std::process::id()));
        std::fs::create_dir(&directory).unwrap();
        let a = directory.join("a");
        let b = directory.join("b");
        for root in [&a, &b] {
            std::fs::create_dir(root).unwrap();
        }
        let system = std::env::var("SystemRoot").unwrap();
        let cmd = PathBuf::from(&system).join(r"System32\cmd.exe");
        let run = |writable: &[PathBuf], command: &str| {
            let program = Program {
                program: &cmd,
                arguments: vec!["cmd.exe".into(), "/d".into(), "/c".into(), command.into()],
                directory: &directory,
                environment: vec![("SYSTEMROOT".into(), system.clone())],
            };
            let started = PreparedSandbox::prepare(writable, &[])
                .unwrap()
                .launch(&program)
                .unwrap();
            let (status, output) = output(&started.tree, started.output);
            (status, String::from_utf8_lossy(&output).into_owned())
        };
        let both = run(
            &[a.clone(), b.clone()],
            r"echo first>a\first.txt & echo first>b\first.txt",
        );
        assert_eq!(both.0, 0, "{both:?}");
        assert!(a.join("first.txt").is_file(), "{both:?}");
        assert!(b.join("first.txt").is_file(), "{both:?}");
        let acl_change = run(
            &[a.clone(), b.clone()],
            r"%SystemRoot%\System32\icacls.exe a\first.txt /grant *S-1-1-0:R",
        );
        assert_ne!(acl_change.0, 0, "the process can write the object but cannot grant access: {acl_change:?}");

        let narrowed = run(
            std::slice::from_ref(&a),
            r"type b\first.txt & echo next>a\next.txt & echo blocked>b\next.txt",
        );
        assert_ne!(narrowed.0, 0, "{narrowed:?}");
        assert!(narrowed.1.contains("first"), "{narrowed:?}");
        assert!(a.join("next.txt").is_file(), "{narrowed:?}");
        assert!(!b.join("next.txt").exists(), "{narrowed:?}");
        for file in [a.join("first.txt"), a.join("next.txt"), b.join("first.txt")] {
            std::fs::remove_file(file).unwrap();
        }
        for root in [&a, &b, &directory] {
            std::fs::remove_dir(root).unwrap();
        }
    }

    #[test]
    // @scenario rust-windows-sandbox-invalid-root@12bdae56f67455b8
    fn all_roots_are_validated_before_granting_any_acl() {
        use std::process::Command;
        let directory =
            std::env::temp_dir().join(format!("anywhere-token-prepare-{}", std::process::id()));
        let writable = directory.join("writable");
        let actual = directory.join("actual");
        let junction = directory.join("junction");
        for root in [&directory, &writable, &actual] {
            std::fs::create_dir(root).unwrap();
        }
        struct Cleanup([PathBuf; 4]);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                for path in &self.0 {
                    let _ = std::fs::remove_dir(path);
                }
            }
        }
        let _cleanup = Cleanup([
            junction.clone(),
            actual.clone(),
            writable.clone(),
            directory.clone(),
        ]);
        let system = PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join("System32");
        let list = |path: &PathBuf| {
            let output = Command::new(system.join("icacls.exe"))
                .arg(path)
                .output()
                .unwrap();
            assert!(output.status.success(), "{:?}", output);
            output.stdout
        };
        // A junction can be created by an ordinary Windows user on NTFS.
        let result = Command::new(system.join("cmd.exe"))
            .current_dir(&directory)
            .args(["/d", "/c", "mklink", "/J", "junction", "actual"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{:?}", result);
        let original = list(&writable);
        let target_original = list(&actual);
        let assert_refused = |last: PathBuf| {
            let scope = PreparedSandbox::prepare(&[writable.clone(), last], &[]);
            assert_eq!(
                scope
                    .err()
                    .expect("invalid write scope was accepted")
                    .step(),
                "sandbox_invalid_root"
            );
            assert_eq!(list(&writable), original);
            assert_eq!(list(&actual), target_original);
        };
        assert_refused(junction.clone());
        assert_refused(junction.join(".."));
        assert_refused(PathBuf::from(r"C:\"));
        let overlapping = PreparedSandbox::prepare(std::slice::from_ref(&writable), &[&directory]);
        assert_eq!(
            overlapping
                .err()
                .expect("protected root was accepted")
                .step(),
            "sandbox_protected_root_overlap"
        );
        assert_eq!(list(&writable), original);
    }

    #[test]
    // @scenario rust-windows-sandbox-process-tree@0dc0dcf7745d2565
    fn restricted_job_reaps_a_descendant_after_the_leader_exits() {
        use std::process::{Command, Stdio};
        const ROLE: &str = "ANYWHERE_RESTRICTED_JOB_FIXTURE_ROLE";
        const NAME: &str =
            "sandbox_token::tests::restricted_job_reaps_a_descendant_after_the_leader_exits";
        let executable = std::env::current_exe().unwrap();
        match std::env::var(ROLE).as_deref() {
            Ok("leader") => {
                // Keep the Job and token inherited. Parent exit and pipe EOF
                // are independent facts, so the parent is observed by handle.
                Command::new(&executable)
                    .args(["--exact", NAME, "--nocapture"])
                    .env(ROLE, "descendant")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap();
                return;
            }
            Ok("descendant") => {
                assert!(std::fs::write("../outside.txt", "forbidden").is_err());
                std::fs::write("alive.txt", "descendant ran under the restricted token").unwrap();
                // Bound the life of this fixture even if a bug breaks Job inheritance.
                std::thread::park_timeout(Duration::from_secs(30));
                return;
            }
            _ => {}
        }

        let directory =
            std::env::temp_dir().join(format!("anywhere-token-child-{}", std::process::id()));
        let writable = directory.join("allowed");
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(self.0.join("allowed/alive.txt"));
                let _ = std::fs::remove_file(self.0.join("outside.txt"));
                let _ = std::fs::remove_dir(self.0.join("allowed"));
                let _ = std::fs::remove_dir(&self.0);
            }
        }
        std::fs::create_dir(&directory).unwrap();
        let _cleanup = Cleanup(directory.clone());
        std::fs::create_dir(&writable).unwrap();
        let system = std::env::var("SystemRoot").unwrap();
        let program = Program {
            program: &executable,
            arguments: vec![
                "fixture".into(),
                "--exact".into(),
                NAME.into(),
                "--nocapture".into(),
            ],
            directory: &writable,
            environment: vec![
                (ROLE.to_owned(), "leader".to_owned()),
                ("SYSTEMROOT".into(), system),
            ],
        };
        let mut started = PreparedSandbox::prepare(std::slice::from_ref(&writable), &[])
            .unwrap()
            .launch(&program)
            .unwrap();
        started.tree.enroll().unwrap();
        let leader = started.tree.leader_view().unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        while !leader.exited() || !writable.join("alive.txt").is_file() {
            assert!(
                Instant::now() < deadline,
                "restricted leader or descendant not observed: leader exited={}, status={:?}, marker={}",
                leader.exited(),
                started.tree.exit_code(),
                writable.join("alive.txt").is_file()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(started.tree.exit_code(), Some(0));
        assert!(!directory.join("outside.txt").exists());
        assert_eq!(
            started.tree.active().unwrap(),
            1,
            "the Job still owns the live descendant"
        );
        started.tree.terminate(Duration::from_secs(5)).unwrap();
        assert!(
            started.tree.tree_gone().unwrap(),
            "the surviving descendant was reaped"
        );
        let (status, text) = output(&started.tree, started.output);
        assert_eq!(status, 0, "{}", String::from_utf8_lossy(&text));
    }
}
