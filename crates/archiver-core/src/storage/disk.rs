//! The space of the filesystem a store lives on, as Java's
//! `File.getTotalSpace` and `getUsableSpace` give it.

use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    pub total: u64,
    /// What an unprivileged writer may still use.
    pub available: u64,
}

/// The space of the filesystem holding `path`, or its nearest existing
/// ancestor while `path` is not created yet (Java
/// `PVPath.getParentPathForCreation`). Blocks on a hung mount.
pub fn disk_space(path: &Path) -> std::io::Result<DiskSpace> {
    let existing = path.ancestors().find(|p| p.exists()).unwrap_or(path);
    statvfs(existing)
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
}
