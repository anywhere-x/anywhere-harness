//! The machine policy scrypt verifier (AM-01): 16-byte random salt, the
//! contract's N/r/p parameters, and no plaintext that outlives a call.

use rand::rngs::OsRng;
use scrypt::{
    Params, Scrypt,
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
};
use tokio::task::spawn_blocking;
use zeroize::Zeroizing;

use super::policy;

/// The work factor for a verifier this process *creates*.
///
/// AM-01 fixes the production policy (`policy::SCRYPT_LOG_N`, the contract's
/// `policy.const`). That is the value every released engine uses: it is
/// compiled in, is not configurable, and the gate below cannot change it in a
/// release build.
///
/// Integration tests spawn this binary as a subprocess and pay the full policy
/// once per bootstrap, login and set-password. In the unoptimized test profile
/// that is ~2.2s per operation, and it dominated the slowest tests. To keep
/// the suite fast without touching production behaviour, a debug build may
/// lower the work factor *for verifiers it creates* when this variable is set.
/// The gate is deliberately narrow:
///
/// - `#[cfg(debug_assertions)]`: the constant and the only read of it are
///   both under this cfg, so the compiler removes the variable's name and the
///   branch entirely from release and benchmark builds.
/// - It only affects `hash`. `verify` always takes its parameters from the
///   stored verifier (PHC `ln=`, `r=`, `p=`), so it has no gate and is
///   identical in debug and release builds.
/// - Decision record: parent-agent ruling for the test-speed task, option A
///   of three (no issue is registered for it). Running a debug build as a
///   production deployment is not a supported configuration.
#[cfg(debug_assertions)]
const TEST_WORK_FACTOR_VARIABLE: &str = "ANYWHERE_ENGINE_TEST_ADMIN_SCRYPT_LOG_N";

/// log2(N) for verifiers this process creates while the test gate is on.
/// N=1024 (r=8, p=1) is a real scrypt derivation at roughly 1/32 of the
/// production cost, so salt handling, PHC encoding, verification and
/// right/wrong-password discrimination all still exercise genuine scrypt.
#[cfg(debug_assertions)]
const TEST_WORK_FACTOR_LOG_N: u8 = 10;

/// Create-parameters, with the debug-only test gate applied.
///
/// In a non-debug build the second binding is the whole function: no
/// environment variable is read, so the work factor is exactly the policy.
fn creation_params() -> Result<Params, String> {
    #[cfg(debug_assertions)]
    let log_n = creation_log_n(std::env::var_os(TEST_WORK_FACTOR_VARIABLE).as_deref());
    #[cfg(not(debug_assertions))]
    let log_n = policy::SCRYPT_LOG_N;
    creation_params_for(log_n)
}

/// The policy shape at one creation work factor. `Params::new` takes log2(N);
/// the policy declares N itself.
fn creation_params_for(log_n: u8) -> Result<Params, String> {
    Params::new(log_n, policy::SCRYPT_R, policy::SCRYPT_P, policy::SCRYPT_BYTES)
        .map_err(|_| "auth.admin: scrypt policy parameters are invalid".to_owned())
}

/// The creation work factor for one observed value of the test variable.
/// Pure, so the gate is unit-tested without touching the process environment
/// (which in-process tests share). Only compiled in debug builds.
#[cfg(debug_assertions)]
fn creation_log_n(variable: Option<&std::ffi::OsStr>) -> u8 {
    match variable {
        Some(_) => TEST_WORK_FACTOR_LOG_N,
        None => policy::SCRYPT_LOG_N,
    }
}

/// Derive the PHC verifier string for one password. The plaintext lives in a
/// `Zeroizing` buffer and only the verifier is returned for storage.
pub(crate) async fn hash(password: Zeroizing<String>) -> Result<Zeroizing<String>, String> {
    let params = creation_params()?;
    spawn_blocking(move || {
        // SaltString::generate draws a fresh salt of the policy length.
        let salt = SaltString::generate(&mut OsRng);
        let verifier = Scrypt
            .hash_password_customized(password.as_bytes(), None, None, params, &salt)
            .map_err(|_| "cannot derive the administrator password verifier".to_owned())?;
        Ok(Zeroizing::new(verifier.to_string()))
    })
    .await
    .map_err(|_| "cannot derive the administrator password verifier".to_owned())?
}

/// Check one password against a stored PHC verifier. A malformed verifier is
/// a verification failure, never a panic or a configuration echo.
///
/// The work factor comes from the stored verifier, never from this process:
/// the `password_hash` verifier re-derives with the parameters recorded in the
/// PHC string. This function therefore has no test gate.
pub(crate) async fn verify(password: Zeroizing<String>, verifier: String) -> Result<bool, String> {
    spawn_blocking(move || {
        let parsed = PasswordHash::new(&verifier)
            .map_err(|_| "the stored administrator verifier is unreadable".to_owned())?;
        Ok(Scrypt.verify_password(password.as_bytes(), &parsed).is_ok())
    })
    .await
    .map_err(|_| "cannot verify the administrator password".to_owned())?
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unpadded base64 length of `bytes` bytes.
    const fn base64_len(bytes: usize) -> usize {
        (bytes * 4 + 2) / 3
    }

    /// Everything except the work factor is the policy, whatever the gate does.
    /// `len` has no public accessor on `scrypt::Params`, so the output length is
    /// pinned through a cheap derivation instead: 32 bytes is 43 base64
    /// characters without padding, and that is the verifier's last field.
    #[cfg(debug_assertions)]
    #[test]
    fn creation_params_keep_the_policy_shape() {
        for variable in [None, Some(std::ffi::OsStr::new("1"))] {
            let params = creation_params_for(creation_log_n(variable)).unwrap();
            assert_eq!(params.r(), policy::SCRYPT_R, "{variable:?}");
            assert_eq!(params.p(), policy::SCRYPT_P, "{variable:?}");
            // The gate can only lower the factor, never raise it.
            assert!(params.log_n() <= policy::SCRYPT_LOG_N, "{variable:?}");

            let salt = SaltString::generate(&mut OsRng);
            let verifier = Scrypt
                .hash_password_customized(b"formal-password-2", None, None, params, &salt)
                .unwrap()
                .to_string();
            let output = verifier.rsplit('$').next().unwrap();
            assert_eq!(output.len(), base64_len(policy::SCRYPT_BYTES), "{variable:?}");
        }
    }

    /// The gate: unset is exactly the production factor; set is the lowered
    /// one. Pure, so it needs no process-environment mutation.
    #[cfg(debug_assertions)]
    #[test]
    fn the_gate_lowers_the_factor_only_when_set() {
        assert_eq!(creation_log_n(None), policy::SCRYPT_LOG_N);
        assert_eq!(creation_log_n(Some(std::ffi::OsStr::new("1"))), TEST_WORK_FACTOR_LOG_N);
        assert!(TEST_WORK_FACTOR_LOG_N < policy::SCRYPT_LOG_N);
        // Any value counts as "set"; the variable is a flag, not a number, so a
        // stray value can never raise the factor above the policy.
        for value in ["", "0", "15", "99", "garbage"] {
            assert_eq!(creation_log_n(Some(std::ffi::OsStr::new(value))), TEST_WORK_FACTOR_LOG_N, "{value:?}");
        }
    }

    /// Verification follows the stored verifier's own parameters: a verifier
    /// recorded at a cheap factor still round-trips through the unchanged
    /// `verify` path, and a wrong password still fails.
    #[tokio::test]
    async fn verify_uses_the_stored_verifiers_parameters() {
        let cheap = Params::new(1, policy::SCRYPT_R, policy::SCRYPT_P, policy::SCRYPT_BYTES).unwrap();
        let salt = SaltString::generate(&mut OsRng);
        let verifier = Scrypt
            .hash_password_customized(b"formal-password-2", None, None, cheap, &salt)
            .unwrap()
            .to_string();
        assert!(verifier.contains("ln=1,"), "{verifier}");
        assert!(verify(Zeroizing::new("formal-password-2".to_owned()), verifier.clone()).await.unwrap());
        assert!(!verify(Zeroizing::new("formal-password-3".to_owned()), verifier).await.unwrap());
    }

    /// A malformed stored verifier is reported, never a panic and never a
    /// false accept: `PasswordHash::new` rejects both an empty string and a
    /// non-PHC string, which `verify` surfaces as `Err`. The caller maps that
    /// to `ADMIN_STORE_UNAVAILABLE`, distinct from `Ok(false)` (wrong
    /// password), so this test pins the distinction the caller relies on.
    #[tokio::test]
    async fn a_malformed_verifier_is_an_error_not_a_rejection_or_a_panic() {
        for malformed in ["", "not-a-phc-string"] {
            let outcome = verify(Zeroizing::new("formal-password-2".to_owned()), malformed.to_owned()).await;
            assert!(outcome.is_err(), "{malformed:?} must be Err, got {outcome:?}");
        }
    }
}
