//! A one-shot UAC helper creates the account for the requesting Windows user.
//! Only the unelevated process writes the current user's DPAPI vault.

#![allow(unsafe_code)]

use std::{
    mem::size_of,
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    ptr::{null, null_mut},
    thread,
    time::{Duration, Instant},
};

use windows_sys::Win32::{
    Foundation::{ERROR_FILE_NOT_FOUND, ERROR_PIPE_BUSY, WAIT_OBJECT_0, WAIT_TIMEOUT},
    Security::{EqualSid, GetLengthSid, RevertToSelf, TOKEN_QUERY, TOKEN_USER, TokenUser},
    System::{
        Com::{COINIT_APARTMENTTHREADED, COINIT_DISABLE_OLE1DDE, CoInitializeEx, CoUninitialize},
        Pipes::ImpersonateNamedPipeClient,
        Threading::{GetCurrentThread, OpenThreadToken, WaitForSingleObject},
    },
    UI::{
        Shell::{SEE_MASK_NOASYNC, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW, ShellExecuteExW},
        WindowsAndMessaging::SW_HIDE,
    },
};
use zeroize::Zeroizing;

use crate::{
    job::{LaunchError, command_line_for, last_error},
    sandbox_account::{
        PASSWORD_BYTES, create_or_verify, current_user_sid_text, name_for_sid, require_admin,
        sid_text, system_directory, valid_password,
    },
    sandbox_token::{Sid, query},
    sandbox_worker_pipe::{Server, connect, random_key, read_bytes, write_bytes},
};

const EXCHANGE_BUDGET: Duration = Duration::from_secs(25);
const READY: &[u8; 8] = b"AWPV1OK!";

pub(super) fn run_elevated(
    password: &[u8],
    persist: impl FnOnce() -> Result<(), LaunchError>,
) -> Result<(), LaunchError> {
    let key = random_key()?;
    let owner_sid = current_user_sid_text()?;
    let process = elevate(&key, &owner_sid)?;
    let deadline = Instant::now() + EXCHANGE_BUDGET;
    let mut pipe = loop {
        match connect(&key, process.pid, deadline) {
            Ok(pipe) => break pipe,
            Err(error)
                if error.step() == "sandbox_worker_pipe_open"
                    && matches!(error.code(), ERROR_FILE_NOT_FOUND | ERROR_PIPE_BUSY) => {}
            Err(error) => return Err(error),
        }
        // SAFETY: process owns a handle to the UAC helper.
        if unsafe { WaitForSingleObject(process.handle.as_raw_handle(), 0) } == WAIT_OBJECT_0 {
            return Err(LaunchError::at("sandbox_provision_helper_exited", 0));
        }
        if Instant::now() >= deadline {
            return Err(LaunchError::at(
                "sandbox_provision_connect_timeout",
                WAIT_TIMEOUT,
            ));
        }
        thread::sleep(Duration::from_millis(20));
    };
    persist()?;
    write_bytes(&mut pipe, password)?;
    let mut reply = [0; READY.len()];
    read_bytes(&mut pipe, &mut reply, deadline)?;
    if &reply != READY {
        return Err(LaunchError::at("sandbox_provision_not_confirmed", 0));
    }
    Ok(())
}

pub(super) fn serve_elevated(
    key: &str,
    owner_sid: &str,
    broker_pid: u32,
) -> Result<(), LaunchError> {
    require_admin()?;
    let sid = Sid::parse(owner_sid)?;
    let owner_sid = sid_text(sid.raw())?;
    let mut pipe = Server::create_named(key.to_owned(), &current_user_sid_text()?, &owner_sid)?;
    let deadline = Instant::now() + EXCHANGE_BUDGET;
    pipe.accept(broker_pid, deadline)?;
    let mut password = Zeroizing::new([0; PASSWORD_BYTES]);
    read_bytes(pipe.file(), &mut *password, deadline)?;
    let name = authenticated_account_name(pipe.file(), &sid)?;
    if !valid_password(&*password) {
        return Err(LaunchError::at("sandbox_account_credential_format", 0));
    }
    // authenticated_account_name has reverted the identification context.
    create_or_verify(&name, &*password)?;
    write_bytes(pipe.file(), READY)
}

fn authenticated_account_name(
    pipe: &std::fs::File,
    claimed_owner: &Sid,
) -> Result<String, LaunchError> {
    let token = {
        // SAFETY: this identifies the sender of the last pipe read. Clients
        // open with SECURITY_IDENTIFICATION, so the helper cannot act as them.
        if unsafe { ImpersonateNamedPipeClient(pipe.as_raw_handle()) } == 0 {
            return Err(LaunchError::at(
                "sandbox_provision_identify_broker",
                last_error(),
            ));
        }
        struct Identification;
        impl Drop for Identification {
            fn drop(&mut self) {
                // SAFETY: this thread owns the active identification context.
                if unsafe { RevertToSelf() } == 0 {
                    std::process::abort();
                }
            }
        }
        let _identification = Identification;
        let mut token = null_mut();
        // SAFETY: the thread pseudohandle and writable output pointer are valid.
        if unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &mut token) } == 0 {
            return Err(LaunchError::at(
                "sandbox_provision_broker_token",
                last_error(),
            ));
        }
        // SAFETY: OpenThreadToken returned an owned handle.
        unsafe { OwnedHandle::from_raw_handle(token) }
    };
    let buffer = query(token.as_raw_handle(), TokenUser)?;
    // SAFETY: query provides a complete aligned TOKEN_USER record.
    let sid = unsafe { (*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    // SAFETY: both SID allocations are live and valid.
    if sid.is_null() || unsafe { EqualSid(sid, claimed_owner.raw()) } == 0 {
        return Err(LaunchError::at("sandbox_provision_broker_identity", 0));
    }
    // SAFETY: Windows supplies the SID and its byte length together.
    let bytes = unsafe { std::slice::from_raw_parts(sid.cast::<u8>(), GetLengthSid(sid) as usize) };
    Ok(name_for_sid(bytes))
}

struct ElevatedProcess {
    handle: OwnedHandle,
    pid: u32,
}

fn elevate(key: &str, owner_sid: &str) -> Result<ElevatedProcess, LaunchError> {
    // SAFETY: the broker calls ShellExecute from the current thread after initializing COM.
    let result = unsafe {
        CoInitializeEx(
            null(),
            (COINIT_APARTMENTTHREADED | COINIT_DISABLE_OLE1DDE) as u32,
        )
    };
    if result < 0 {
        return Err(LaunchError::at(
            "sandbox_provision_shell_initialize",
            result as u32,
        ));
    }
    struct Com;
    impl Drop for Com {
        fn drop(&mut self) {
            // SAFETY: this guard balances one successful CoInitializeEx on this thread.
            unsafe { CoUninitialize() };
        }
    }
    let _com = Com;
    let device =
        std::env::current_exe().map_err(|_| LaunchError::at("sandbox_provision_helper_path", 0))?;
    let executable: Vec<u16> = device.as_os_str().encode_wide().chain([0]).collect();
    let verb = wide("runas");
    let directory = wide(&system_directory()?);
    let parameters = wide(&command_line_for(&[
        "sandbox-account".into(),
        "__provision".into(),
        key.to_owned(),
        owner_sid.to_owned(),
        std::process::id().to_string(),
    ]));
    let mut request = SHELLEXECUTEINFOW {
        cbSize: size_of::<SHELLEXECUTEINFOW>() as u32,
        fMask: SEE_MASK_NOCLOSEPROCESS | SEE_MASK_NOASYNC,
        lpVerb: verb.as_ptr(),
        lpFile: executable.as_ptr(),
        lpDirectory: directory.as_ptr(),
        lpParameters: parameters.as_ptr(),
        nShow: SW_HIDE,
        ..Default::default()
    };
    // SAFETY: the initialized structure references live, terminated strings.
    if unsafe { ShellExecuteExW(&mut request) } == 0 || request.hProcess.is_null() {
        return Err(LaunchError::at("sandbox_provision_elevation", last_error()));
    }
    // SAFETY: we requested the process handle and the call transferred it.
    let handle = unsafe { OwnedHandle::from_raw_handle(request.hProcess) };
    // SAFETY: the process handle is valid and remains live.
    let pid =
        unsafe { windows_sys::Win32::System::Threading::GetProcessId(handle.as_raw_handle()) };
    if pid == 0 {
        return Err(LaunchError::at(
            "sandbox_provision_helper_pid",
            last_error(),
        ));
    }
    Ok(ElevatedProcess { handle, pid })
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provisioning_uses_the_sid_from_the_authenticated_pipe_client() {
        let owner = current_user_sid_text().unwrap();
        let sid = Sid::parse(&owner).unwrap();
        let foreign = Sid::parse("S-1-5-21-100-200-300-1001").unwrap();
        for claimed in [&sid, &foreign] {
            let key = random_key().unwrap();
            let mut server = Server::create_named(key.clone(), &owner, &owner).unwrap();
            let pid = std::process::id();
            let client = thread::spawn(move || {
                let mut pipe = connect(&key, pid, Instant::now() + EXCHANGE_BUDGET).unwrap();
                write_bytes(&mut pipe, b"fixture").unwrap();
            });
            let deadline = Instant::now() + EXCHANGE_BUDGET;
            server.accept(pid, deadline).unwrap();
            let mut message = [0; 7];
            read_bytes(server.file(), &mut message, deadline).unwrap();
            assert_eq!(&message, b"fixture");
            let result = authenticated_account_name(server.file(), claimed);
            if std::ptr::eq(claimed, &sid) {
                assert_eq!(
                    result.unwrap(),
                    crate::sandbox_account::account_name().unwrap()
                );
            } else {
                assert_eq!(
                    result.unwrap_err().step(),
                    "sandbox_provision_broker_identity"
                );
            }
            client.join().unwrap();
        }
    }
}
