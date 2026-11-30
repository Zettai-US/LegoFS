//! Environment lookups that also honour the pre-rename `BADFS_*` names.
//!
//! `var` and `var_os` are drop-in replacements for their `std::env`
//! counterparts. For a `LEGOFS_<suffix>` key the current name wins; when it is
//! unset, the legacy `BADFS_<suffix>` value is returned instead. Other keys are
//! looked up unchanged.

use std::env::VarError;
use std::ffi::{OsStr, OsString};

pub const ENV_PREFIX: &str = "LEGOFS_";
pub const LEGACY_ENV_PREFIX: &str = "BADFS_";

/// Returns the legacy alias of a `LEGOFS_*` variable name, if it has one.
pub fn legacy_name(key: &OsStr) -> Option<OsString> {
    let suffix = key.to_str()?.strip_prefix(ENV_PREFIX)?;
    Some(format!("{LEGACY_ENV_PREFIX}{suffix}").into())
}

pub fn var_os<K: AsRef<OsStr>>(key: K) -> Option<OsString> {
    let key = key.as_ref();
    std::env::var_os(key).or_else(|| std::env::var_os(legacy_name(key)?))
}

pub fn var<K: AsRef<OsStr>>(key: K) -> Result<String, VarError> {
    match var_os(key) {
        Some(value) => value.into_string().map_err(VarError::NotUnicode),
        None => Err(VarError::NotPresent),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_alias_is_used_only_when_current_name_is_unset() {
        let suffix = format!("ENV_COMPAT_TEST_{}", std::process::id());
        let current = format!("{ENV_PREFIX}{suffix}");
        let legacy = format!("{LEGACY_ENV_PREFIX}{suffix}");

        assert_eq!(var(&current), Err(VarError::NotPresent));

        std::env::set_var(&legacy, "legacy");
        assert_eq!(var(&current).as_deref(), Ok("legacy"));
        assert_eq!(var_os(&current), Some(OsString::from("legacy")));

        std::env::set_var(&current, "current");
        assert_eq!(var(&current).as_deref(), Ok("current"));

        std::env::remove_var(&current);
        std::env::remove_var(&legacy);
        assert_eq!(var_os(&current), None);
    }

    #[test]
    fn keys_outside_the_legofs_namespace_have_no_alias() {
        assert_eq!(legacy_name(OsStr::new("PATH")), None);
        assert_eq!(legacy_name(OsStr::new("BADFS_X")), None);
        assert_eq!(
            legacy_name(OsStr::new("LEGOFS_LIFECYCLE_DEVICE")),
            Some(OsString::from("BADFS_LIFECYCLE_DEVICE"))
        );
    }
}
