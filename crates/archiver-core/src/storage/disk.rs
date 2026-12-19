//! The space of the filesystem a store lives on, as Java's
//! `File.getTotalSpace` and `getUsableSpace` give it.

use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    pub total: u64,
    /// What an unprivileged writer may still use.
    pub available: u64,
}

/// The space of the filesystem holding `path`, or, while `path` is not
/// created yet, of its nearest existing ancestor, where it will be
/// (Java reads the root itself and fails then). A path that cannot be
/// looked up, as on a stale mount, is an error, not an absent one.
/// Blocks on a hung mount.
pub fn disk_space(path: &Path) -> std::io::Result<DiskSpace> {
    for ancestor in path.ancestors() {
        if ancestor.try_exists()? {
            return statvfs(ancestor);
        }
    }
    statvfs(path)
}

#[cfg(unix)]
fn statvfs(path: &Path) -> std::io::Result<DiskSpace> {
    use std::os::unix::ffi::OsStrExt;

    let path = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let mut st = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is NUL-terminated and `st` is only read once
    // statvfs has filled it.
    let st = unsafe {
        if libc::statvfs(path.as_ptr(), st.as_mut_ptr()) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        st.assume_init()
    };
    let bytes =
        |blocks| u64::try_from(u128::from(blocks) * st.f_frsize as u128).unwrap_or(u64::MAX);
    Ok(DiskSpace {
        total: bytes(st.f_blocks),
        available: bytes(st.f_bavail),
    })
}

#[cfg(not(unix))]
fn statvfs(_: &Path) -> std::io::Result<DiskSpace> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "filesystem space is read only on unix",
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_path_not_created_yet_reads_its_nearest_ancestor() {
        let dir = tempfile::tempdir().unwrap();
        let here = disk_space(dir.path()).unwrap();
        assert!(here.total >= here.available && here.total > 0, "{here:?}");
        let later = disk_space(&dir.path().join("sts/not/yet")).unwrap();
        assert_eq!(later.total, here.total);
    }

    /// A path that cannot be looked up is an error: the filesystem above
    /// it is not the store's.
    #[test]
    fn a_path_that_cannot_be_looked_up_is_an_error() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let shut = dir.path().join("shut");
        std::fs::create_dir_all(shut.join("lts")).unwrap();
        std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(0o000)).unwrap();
        let read = disk_space(&shut.join("lts"));
        std::fs::set_permissions(&shut, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(read.is_err(), "{read:?}");
    }
}
