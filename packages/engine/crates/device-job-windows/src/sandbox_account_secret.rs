//! Store the account password under the installing Windows user's identity.

#![allow(unsafe_code)]

use std::{
    mem::size_of,
    ptr::{null, null_mut},
};

use windows_sys::Win32::{
    Foundation::{ERROR_ALREADY_EXISTS, ERROR_FILE_NOT_FOUND},
    Security::{
        Authorization::{GetSecurityInfo, SE_REGISTRY_KEY},
        Cryptography::{
            CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
        },
        EqualSid, GetAce, LABEL_SECURITY_INFORMATION, SECURITY_ATTRIBUTES,
        SYSTEM_MANDATORY_LABEL_ACE,
    },
    Storage::FileSystem::READ_CONTROL,
    System::{
        Registry::{
            HKEY, HKEY_CURRENT_USER, KEY_QUERY_VALUE, KEY_SET_VALUE, REG_BINARY,
            REG_OPTION_NON_VOLATILE, RegCloseKey, RegCreateKeyExW, RegFlushKey, RegOpenKeyExW,
            RegQueryValueExW, RegSetValueExW,
        },
        SystemServices::{
            SYSTEM_MANDATORY_LABEL_ACE_TYPE, SYSTEM_MANDATORY_LABEL_NO_READ_UP,
            SYSTEM_MANDATORY_LABEL_NO_WRITE_UP,
        },
    },
};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    job::{LaunchError, last_error},
    sandbox_token::{Local, Sid, private_descriptor_for_secret},
};

const KEY_NAME: &str = r"Software\Anywhere.WindowsSandbox.LocalAccount.v2";
const PASSWORD_VALUE: &str = "password";
const ACCOUNT_SID_VALUE: &str = "account-sid";
const MAX_BLOB: usize = 4096;

pub(super) fn read() -> Result<Option<Zeroizing<Vec<u8>>>, LaunchError> {
    read_from(KEY_NAME, PASSWORD_VALUE)
}

pub(super) fn write(password: &[u8]) -> Result<(), LaunchError> {
    write_to(KEY_NAME, PASSWORD_VALUE, password)
}

pub(super) fn read_account_sid() -> Result<Option<Zeroizing<Vec<u8>>>, LaunchError> {
    read_from(KEY_NAME, ACCOUNT_SID_VALUE)
}

pub(super) fn publish_account_sid(sid: &[u8]) -> Result<(), LaunchError> {
    write_to(KEY_NAME, ACCOUNT_SID_VALUE, sid)
}

fn read_from(path: &str, value: &str) -> Result<Option<Zeroizing<Vec<u8>>>, LaunchError> {
    let name = wide(path);
    let mut raw = null_mut();
    // SAFETY: the path is NUL-terminated and raw is a writable HKEY out-pointer.
    let code = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            name.as_ptr(),
            0,
            KEY_QUERY_VALUE | READ_CONTROL,
            &mut raw,
        )
    };
    if code == ERROR_FILE_NOT_FOUND {
        return Ok(None);
    }
    check(code, "sandbox_account_open_secret")?;
    let key = Key(raw);
    key.verify_label()?;
    key.encrypted_value(value)?
        .map(|mut bytes| transform(&mut bytes, false))
        .transpose()
}

fn write_to(path: &str, value: &str, payload: &[u8]) -> Result<(), LaunchError> {
    let mut clear = Zeroizing::new(payload.to_vec());
    let encrypted = transform(&mut clear, true)?;
    let descriptor = private_descriptor_for_secret().map_err(|error| {
        LaunchError::at(
            "sandbox_account_secret_descriptor",
            error.raw_os_error().unwrap_or_default() as u32,
        )
    })?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.raw(),
        bInheritHandle: 0,
    };
    let name = wide(path);
    let mut raw = null_mut();
    // SAFETY: the native descriptor and encoded path remain live on this call.
    let code = unsafe {
        RegCreateKeyExW(
            HKEY_CURRENT_USER,
            name.as_ptr(),
            0,
            null(),
            REG_OPTION_NON_VOLATILE,
            KEY_QUERY_VALUE | KEY_SET_VALUE | READ_CONTROL,
            &attributes,
            &mut raw,
            null_mut(),
        )
    };
    check(code, "sandbox_account_create_secret")?;
    let key = Key(raw);
    key.verify_label()?;
    // The account initialization lock serializes reads followed by publication.
    // A key left empty by an interrupted initialization can be used on retry.
    if key.encrypted_value(value)?.is_some() {
        return Err(LaunchError::at(
            "sandbox_account_secret_already_exists",
            ERROR_ALREADY_EXISTS,
        ));
    }
    let name = wide(value);
    // SAFETY: the ciphertext and name outlive the value write.
    let code = unsafe {
        RegSetValueExW(
            key.0,
            name.as_ptr(),
            0,
            REG_BINARY,
            encrypted.as_ptr(),
            encrypted.len() as u32,
        )
    };
    check(code, "sandbox_account_write_secret")?;
    // SAFETY: the caller still owns this key.
    check(
        unsafe { RegFlushKey(key.0) },
        "sandbox_account_flush_secret",
    )
}

struct Key(HKEY);

impl Drop for Key {
    fn drop(&mut self) {
        // SAFETY: this owned handle came from RegCreateKeyExW or RegOpenKeyExW.
        unsafe { RegCloseKey(self.0) };
    }
}

impl Key {
    fn encrypted_value(&self, value: &str) -> Result<Option<Vec<u8>>, LaunchError> {
        let name = wide(value);
        let mut data = vec![0; MAX_BLOB];
        let mut kind = 0;
        let mut length = MAX_BLOB as u32;
        // SAFETY: the key and NUL-terminated value name are live and the output
        // buffer has its advertised capacity.
        let code = unsafe {
            RegQueryValueExW(
                self.0,
                name.as_ptr(),
                null(),
                &mut kind,
                data.as_mut_ptr(),
                &mut length,
            )
        };
        if code == ERROR_FILE_NOT_FOUND {
            return Ok(None);
        }
        check(code, "sandbox_account_read_secret")?;
        if kind != REG_BINARY || length == 0 || length as usize > MAX_BLOB {
            return Err(LaunchError::at("sandbox_account_secret_format", 0));
        }
        data.truncate(length as usize);
        Ok(Some(data))
    }

    fn verify_label(&self) -> Result<(), LaunchError> {
        let invalid = || LaunchError::at("sandbox_account_secret_requires_medium_label", 0);
        let mut labels = null_mut();
        let mut sd = null_mut();
        // SAFETY: the key is live and both out-pointers are valid.
        let code = unsafe {
            GetSecurityInfo(
                self.0,
                SE_REGISTRY_KEY,
                LABEL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut labels,
                &mut sd,
            )
        };
        check(code, "sandbox_account_secret_label")?;
        let _descriptor = Local::new(sd);
        // SAFETY: any labels returned by Windows are kept live by the descriptor.
        if labels.is_null() || unsafe { (*labels).AceCount } != 1 {
            return Err(invalid());
        }
        let mut ace = null_mut();
        // SAFETY: an entry is present and ace is a writable out-pointer.
        if unsafe { GetAce(labels, 0, &mut ace) } == 0 || ace.is_null() {
            return Err(invalid());
        }
        // SAFETY: inspect the live header before reading the mask and SID.
        let header = unsafe { &*ace.cast::<windows_sys::Win32::Security::ACE_HEADER>() };
        if u32::from(header.AceType) != SYSTEM_MANDATORY_LABEL_ACE_TYPE
            || usize::from(header.AceSize) < size_of::<SYSTEM_MANDATORY_LABEL_ACE>() + 8
        {
            return Err(invalid());
        }
        // SAFETY: the label's type and minimum size were confirmed.
        let ace = unsafe { &*ace.cast::<SYSTEM_MANDATORY_LABEL_ACE>() };
        let medium = Sid::parse("S-1-16-8192")?;
        let required = SYSTEM_MANDATORY_LABEL_NO_READ_UP | SYSTEM_MANDATORY_LABEL_NO_WRITE_UP;
        // SAFETY: the label contains a live SID following its mask.
        if ace.Mask & required != required
            || unsafe { EqualSid((&raw const ace.SidStart).cast_mut().cast(), medium.raw()) } == 0
        {
            return Err(invalid());
        }
        Ok(())
    }
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

fn check(code: u32, step: &'static str) -> Result<(), LaunchError> {
    if code == 0 {
        Ok(())
    } else {
        Err(LaunchError::at(step, code))
    }
}

fn transform(source: &mut [u8], encrypt: bool) -> Result<Zeroizing<Vec<u8>>, LaunchError> {
    let input = CRYPT_INTEGER_BLOB {
        cbData: source.len() as u32,
        pbData: source.as_mut_ptr(),
    };
    let mut output = CRYPT_INTEGER_BLOB::default();
    // SAFETY: the input and output live through the call and neither API can show UI.
    let ok = unsafe {
        if encrypt {
            CryptProtectData(
                &input,
                null(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        } else {
            CryptUnprotectData(
                &input,
                null_mut(),
                null(),
                null(),
                null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        }
    };
    if ok == 0 {
        return Err(LaunchError::at("sandbox_account_dpapi", last_error()));
    }
    let _buffer = Local::new(output.pbData.cast());
    if output.pbData.is_null() || output.cbData == 0 || output.cbData as usize > MAX_BLOB {
        return Err(LaunchError::at("sandbox_account_secret_format", 0));
    }
    // SAFETY: DPAPI owns an initialized allocation of exactly this length.
    let bytes = unsafe { std::slice::from_raw_parts_mut(output.pbData, output.cbData as usize) };
    let copy = Zeroizing::new(bytes.to_vec());
    bytes.zeroize();
    Ok(copy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        path::PathBuf,
        time::{Duration, Instant},
    };
    use windows_sys::Win32::System::Registry::RegDeleteKeyW;

    #[test]
    fn the_encrypted_secret_is_bound_to_medium_integrity_and_existing_values() {
        let mut nonce = [0u8; 16];
        super::super::sandbox_account::fill_random(&mut nonce).unwrap();
        let path = format!(
            r"Software\AnywhereCredentialFixture.{:032x}",
            u128::from_le_bytes(nonce)
        );
        struct Fixture(Vec<u16>);
        impl Drop for Fixture {
            fn drop(&mut self) {
                // SAFETY: a unique, NUL-terminated leaf created by this test.
                unsafe { RegDeleteKeyW(HKEY_CURRENT_USER, self.0.as_ptr()) };
            }
        }
        let _fixture = Fixture(wide(&path));
        let marker = b"credential-store-fixture-data";
        assert!(read_from(&path, PASSWORD_VALUE).unwrap().is_none());
        write_to(&path, PASSWORD_VALUE, marker).unwrap();
        assert_eq!(
            read_from(&path, PASSWORD_VALUE)
                .unwrap()
                .unwrap()
                .as_slice(),
            marker
        );
        assert_eq!(
            write_to(&path, PASSWORD_VALUE, b"another fixture")
                .unwrap_err()
                .step(),
            "sandbox_account_secret_already_exists"
        );
        assert_eq!(
            read_from(&path, PASSWORD_VALUE)
                .unwrap()
                .unwrap()
                .as_slice(),
            marker
        );

        assert!(read_from(&path, ACCOUNT_SID_VALUE).unwrap().is_none());
        let sid = b"test-sandbox-sid";
        write_to(&path, ACCOUNT_SID_VALUE, sid).unwrap();
        assert_eq!(
            read_from(&path, ACCOUNT_SID_VALUE)
                .unwrap()
                .unwrap()
                .as_slice(),
            sid
        );
        assert_eq!(
            read_from(&path, PASSWORD_VALUE)
                .unwrap()
                .unwrap()
                .as_slice(),
            marker
        );

        let system = std::env::var_os("SystemRoot").unwrap();
        let reg = PathBuf::from(&system).join(r"System32\reg.exe");
        let directory = reg.parent().unwrap();
        let make = |system: &std::ffi::OsStr| crate::job::Program {
            program: &reg,
            arguments: vec![
                reg.to_string_lossy().into_owned(),
                "query".into(),
                format!(r"HKCU\{path}"),
                "/v".into(),
                PASSWORD_VALUE.into(),
            ],
            directory,
            environment: vec![("SYSTEMROOT".into(), system.to_str().unwrap().to_owned())],
        };
        let verify = |started: crate::job::Started, expected| {
            let deadline = Instant::now() + Duration::from_secs(3);
            while !started.tree.leader_exited() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            if !started.tree.leader_exited() {
                started.tree.terminate(Duration::from_secs(3)).unwrap();
                panic!("the registry probe did not finish");
            }
            assert_eq!(started.tree.exit_code(), Some(expected));
        };
        verify(crate::job::launch(&make(&system)).unwrap(), 0);
        verify(
            crate::job::PreparedSandbox::prepare(&[], &[])
                .unwrap()
                .launch(&make(&system))
                .unwrap(),
            1,
        );
    }
}
