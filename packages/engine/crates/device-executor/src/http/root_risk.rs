//! The operator's acceptance for running a Runtime as root, shared by every install-management
//! check so the name and the judgment exist exactly once. Not gated on Linux: the predicate and
//! its test must compile and run everywhere, or a drift in the name would only surface on the
//! one platform the refusal protects.

/// The variable the product sets on every management call after the operator accepted running
/// the Runtime as root. Both the installer's shell and the device binaries read the same name;
/// it is the only way a deliberate root install is distinguished from a mistake.
#[cfg(any(target_os = "linux", test))]
pub(crate) const ROOT_RISK_VARIABLE: &str = "ANYWHERE_ACCEPT_ROOT_RISK";

/// The judgment itself, apart from where the value comes from: only the exact value `1` counts.
/// Any other spelling — including an empty value — leaves the root refusal in place.
#[cfg(any(target_os = "linux", test))]
fn accepts_root_risk(value: Option<&std::ffi::OsStr>) -> bool {
    value == Some(std::ffi::OsStr::new("1"))
}

/// Whether the operator's root acceptance rides this process's environment.
#[cfg(target_os = "linux")]
pub(crate) fn root_risk_accepted() -> bool {
    accepts_root_risk(std::env::var_os(ROOT_RISK_VARIABLE).as_deref())
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_the_exact_acceptance_value_lifts_the_root_refusal() {
        for value in [None, Some(""), Some("0"), Some("true"), Some("yes"), Some(" 1"), Some("1 ")] {
            assert!(!super::accepts_root_risk(value.map(std::ffi::OsStr::new)), "value {value:?} must not pass");
        }
        assert!(super::accepts_root_risk(Some(std::ffi::OsStr::new("1"))));
    }
}
