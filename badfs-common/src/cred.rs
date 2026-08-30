use serde::{Deserialize, Serialize};

/// Caller credentials forwarded with every mutating RPC.
///
/// `uid == 0` bypasses permission checks, matching Linux behaviour.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize)]
pub struct Cred {
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
}

impl Cred {
    pub fn root() -> Self {
        Self {
            uid: 0,
            gid: 0,
            groups: Vec::new(),
        }
    }

    pub fn from_current_process() -> Self {
        unsafe {
            let uid = libc::geteuid();
            let gid = libc::getegid();
            // Don't bother fetching getgroups for the prototype; the server
            // only checks owner / group / other against uid+gid.
            Self {
                uid,
                gid,
                groups: Vec::new(),
            }
        }
    }

    pub fn is_root(&self) -> bool {
        self.uid == 0
    }

    pub fn in_group(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.iter().any(|g| *g == gid)
    }

    /// Permission check against a POSIX mode. `want` is a bitwise-or of
    /// `libc::R_OK`, `libc::W_OK`, `libc::X_OK`.
    pub fn check_access(&self, mode: u32, owner_uid: u32, owner_gid: u32, want: u32) -> bool {
        if self.is_root() {
            return true;
        }
        let perm_bits = if self.uid == owner_uid {
            (mode >> 6) & 0o7
        } else if self.in_group(owner_gid) {
            (mode >> 3) & 0o7
        } else {
            mode & 0o7
        };
        let r_ok = libc::R_OK as u32;
        let w_ok = libc::W_OK as u32;
        let x_ok = libc::X_OK as u32;
        if (want & r_ok) != 0 && perm_bits & 0o4 == 0 {
            return false;
        }
        if (want & w_ok) != 0 && perm_bits & 0o2 == 0 {
            return false;
        }
        if (want & x_ok) != 0 && perm_bits & 0o1 == 0 {
            return false;
        }
        true
    }
}
