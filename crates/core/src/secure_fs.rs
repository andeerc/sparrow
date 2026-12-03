//! Private filesystem helpers for SQLite and other local state.
//!
//! On Unix, every component is opened relative to an already-open directory
//! descriptor with `O_NOFOLLOW`. Existing directories are verified, never
//! chmodded: callers must select a dedicated private directory, and shared
//! system directories must not be modified as a side effect.

use anyhow::{bail, Result};
use std::path::Path;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct SqliteInodeId {
    pub dev: u64,
    pub ino: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqliteFileIdentity {
    pub db: Option<SqliteInodeId>,
    pub wal: Option<SqliteInodeId>,
    pub shm: Option<SqliteInodeId>,
}

static ACTIVE_SQLITE_INODES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashSet<SqliteInodeId>>,
> = std::sync::OnceLock::new();

#[derive(Debug)]
pub struct SqliteInodeLease {
    inode: Option<SqliteInodeId>,
    _pin: Option<imp::SqlitePinHandle>,
}

impl SqliteInodeLease {
    pub fn noop_memory() -> Self {
        Self {
            inode: None,
            _pin: None,
        }
    }
}

impl Drop for SqliteInodeLease {
    fn drop(&mut self) {
        if let Some(id) = self.inode.take() {
            let map = ACTIVE_SQLITE_INODES
                .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
            let mut guard = match map.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.remove(&id);
        }
        // Release the O_PATH pin strictly AFTER removing the inode from
        // ACTIVE_SQLITE_INODES so the kernel cannot recycle the inode number
        // to another thread while the old lease entry is still active.
        drop(self._pin.take());
    }
}

pub fn acquire_sqlite_inode_lease(path: &Path, inode: SqliteInodeId) -> Result<SqliteInodeLease> {
    if inode == SqliteInodeId::default() {
        return Ok(SqliteInodeLease {
            inode: None,
            _pin: None,
        });
    }
    let pin = imp::pin_sqlite_db_for_lease(path, inode)?;
    let map = ACTIVE_SQLITE_INODES
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    let mut guard = map
        .lock()
        .map_err(|_| anyhow::anyhow!("SQLite inode lease registry mutex poisoned"))?;
    if !guard.insert(inode) {
        bail!(
            "SQLite database inode ({}, {}) is already open in current process",
            inode.dev,
            inode.ino
        );
    }
    Ok(SqliteInodeLease {
        inode: Some(inode),
        _pin: Some(pin),
    })
}

pub struct SecuredSqliteConnection {
    pub conn: rusqlite::Connection,
    pub pre_open_ids: SqliteFileIdentity,
    pub lease: SqliteInodeLease,
}

#[cfg(unix)]
mod imp {
    use super::*;
    use anyhow::Context;
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    const PRIVATE_DIR_MODE: libc::mode_t = 0o700;
    const PRIVATE_FILE_MODE: libc::mode_t = 0o600;

    fn open_component(parent: &OwnedFd, name: &CString) -> Result<OwnedFd> {
        let fd = unsafe {
            libc::openat(
                parent.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error())
                .context("open directory without following symlinks");
        }
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    fn stat_fd(fd: &OwnedFd) -> Result<libc::stat> {
        let mut stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) } != 0 {
            return Err(std::io::Error::last_os_error())
                .context("inspect private filesystem object");
        }
        Ok(stat)
    }

    // `st_dev` / `st_ino` widths vary across Unix ABIs (`u64` on Linux x86_64 vs `i32`/`u32` on BSD/macOS).
    #[allow(clippy::unnecessary_cast)]
    fn inode_id_from_stat(stat: &libc::stat) -> SqliteInodeId {
        SqliteInodeId {
            dev: stat.st_dev as u64,
            ino: stat.st_ino as u64,
        }
    }

    fn check_directory(fd: &OwnedFd, is_leaf: bool) -> Result<()> {
        let stat = stat_fd(fd)?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFDIR {
            bail!("private path component is not a directory");
        }
        let euid = unsafe { libc::geteuid() };
        if is_leaf && stat.st_uid != euid {
            bail!("private directory is not owned by the current user");
        }
        let writable_by_others = stat.st_mode & 0o022 != 0;
        let safe_sticky_root =
            stat.st_uid == 0 && stat.st_mode & libc::S_ISVTX != 0 && stat.st_mode & 0o002 != 0;
        if !is_leaf && writable_by_others && !safe_sticky_root {
            bail!("ancestor directory is writable by another user");
        }
        if stat.st_uid != euid && stat.st_uid != 0 {
            bail!("ancestor directory is not owned by root or the current user");
        }
        if is_leaf && stat.st_mode & 0o077 != 0 {
            bail!("existing private directory must already have mode 0700; refusing to chmod an existing directory");
        }
        Ok(())
    }

    fn open_directory(path: &Path, require_private_leaf: bool) -> Result<OwnedFd> {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        let root_name = CString::new("/").expect("literal has no nul");
        let root_fd = unsafe {
            libc::open(
                root_name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if root_fd < 0 {
            return Err(std::io::Error::last_os_error()).context("open filesystem root");
        }
        let mut current = unsafe { OwnedFd::from_raw_fd(root_fd) };
        let components = absolute
            .components()
            .filter_map(|component| match component {
                std::path::Component::RootDir | std::path::Component::CurDir => None,
                std::path::Component::Normal(name) => Some(Ok(name)),
                // Do not allow path traversal to escape a verified directory
                // descriptor. Callers should canonicalize their data directory
                // before entering this security boundary.
                std::path::Component::ParentDir => Some(Err(anyhow::anyhow!(
                    "parent components are forbidden in private paths"
                ))),
                std::path::Component::Prefix(_) => {
                    Some(Err(anyhow::anyhow!("unsupported path prefix")))
                }
            });
        let components = components.collect::<Result<Vec<_>>>()?;
        if components.is_empty() {
            if require_private_leaf {
                bail!("filesystem root cannot be used as a private state directory");
            }
            check_directory(&current, false)?;
            return Ok(current);
        }
        for (idx, component) in components.iter().enumerate() {
            let name = CString::new(component.as_bytes()).context("path component contains NUL")?;
            let child = match open_component(&current, &name) {
                Ok(fd) => fd,
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                {
                    if unsafe {
                        libc::mkdirat(current.as_raw_fd(), name.as_ptr(), PRIVATE_DIR_MODE)
                    } != 0
                    {
                        let mkdir_error = std::io::Error::last_os_error();
                        if mkdir_error.kind() != std::io::ErrorKind::AlreadyExists {
                            return Err(mkdir_error).context("create private directory component");
                        }
                    }
                    open_component(&current, &name)?
                }
                Err(error) => return Err(error),
            };
            let leaf = require_private_leaf && idx + 1 == components.len();
            check_directory(&child, leaf)?;
            current = child;
        }
        Ok(current)
    }

    pub fn ensure_private_directory(path: &Path) -> Result<()> {
        let _fd = open_directory(path, true)?;
        Ok(())
    }

    fn open_private_file_in_dir(
        dir: &OwnedFd,
        name: &CString,
        create: bool,
        exclusive: bool,
        require_private_mode: bool,
    ) -> Result<(std::fs::File, SqliteInodeId)> {
        let mut pre_stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                name.as_ptr(),
                &mut pre_stat,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } == 0
        {
            if pre_stat.st_mode & libc::S_IFMT != libc::S_IFREG {
                bail!("private file is not a regular file");
            }
            if pre_stat.st_uid != unsafe { libc::geteuid() } {
                bail!("private file is not owned by the current user");
            }
            if pre_stat.st_nlink != 1 {
                bail!(
                    "private file must have exactly one directory link (st_nlink={})",
                    pre_stat.st_nlink
                );
            }
        } else {
            let err = std::io::Error::last_os_error();
            if !create || err.kind() != std::io::ErrorKind::NotFound {
                return Err(err).context("inspect private file directory entry before open");
            }
        }
        // Opening an existing 0400/0000 file read-only still permits its owner
        // to fchmod the descriptor. Requiring O_RDWR here would make safe
        // repair of overly restrictive legacy key files impossible.
        let access = if create { libc::O_RDWR } else { libc::O_RDONLY };
        let flags = access
            | libc::O_CLOEXEC
            | libc::O_NOFOLLOW
            | if create { libc::O_CREAT } else { 0 }
            | if exclusive { libc::O_EXCL } else { 0 };
        let fd = unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags, PRIVATE_FILE_MODE) };
        if fd < 0 {
            return Err(std::io::Error::last_os_error())
                .context("open private file without following symlinks");
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let stat = stat_fd(&fd)?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG {
            bail!("private file is not a regular file");
        }
        if stat.st_uid != unsafe { libc::geteuid() } {
            bail!("private file is not owned by the current user");
        }
        if stat.st_nlink != 1 {
            bail!(
                "private file must have exactly one directory link (st_nlink={})",
                stat.st_nlink
            );
        }
        // Confirm the directory entry still refers to this sole-link inode before fchmod.
        let mut entry_stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                name.as_ptr(),
                &mut entry_stat,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error())
                .context("verify private directory entry before fchmod");
        }
        if entry_stat.st_dev != stat.st_dev
            || entry_stat.st_ino != stat.st_ino
            || entry_stat.st_nlink != 1
        {
            bail!("private directory entry changed or gained hardlinks before fchmod");
        }
        let re_stat = stat_fd(&fd)?;
        if re_stat.st_dev != stat.st_dev || re_stat.st_ino != stat.st_ino || re_stat.st_nlink != 1 {
            bail!("private file link count changed before fchmod");
        }
        if require_private_mode && stat.st_mode & 0o077 != 0 {
            bail!("existing TLS file has group or other permissions");
        }
        if !require_private_mode && unsafe { libc::fchmod(fd.as_raw_fd(), PRIVATE_FILE_MODE) } != 0
        {
            return Err(std::io::Error::last_os_error())
                .context("restrict private file permissions");
        }
        let inode = inode_id_from_stat(&stat);
        Ok((std::fs::File::from(fd), inode))
    }

    fn open_private_file_impl(
        path: &Path,
        create: bool,
        exclusive: bool,
        require_private_mode: bool,
    ) -> Result<std::fs::File> {
        let name = path
            .file_name()
            .context("private file path has no filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        // A file may live under a system-managed parent such as
        // /etc/ssl/private. Verify that parent through descriptors but never
        // change its mode; only the file itself is tightened to 0600.
        let dir = open_directory(parent, false)?;
        let name = CString::new(name.as_bytes()).context("filename contains NUL")?;
        let (file, _) =
            open_private_file_in_dir(&dir, &name, create, exclusive, require_private_mode)?;
        Ok(file)
    }

    pub fn prepare_private_file(path: &Path) -> Result<()> {
        #[cfg(target_os = "linux")]
        {
            let name = path
                .file_name()
                .context("private file path has no filename")?;
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let dir = open_directory(parent, false)?;
            let c_name = CString::new(name.as_bytes()).context("filename contains NUL")?;
            let euid = unsafe { libc::geteuid() };
            if let Some((path_fd, mut stat)) = pin_sqlite_entry_linux(&dir, &c_name, euid)? {
                if stat.st_mode & 0o077 != 0 {
                    restrict_pinned_sqlite_fd_linux(&dir, &c_name, euid, &path_fd, &mut stat)?;
                }
                return Ok(());
            }
            drop(open_private_file_in_dir(&dir, &c_name, true, true, false)?);
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        {
            drop(open_private_file_impl(path, true, false, false)?);
            Ok(())
        }
    }

    pub fn open_private_file(path: &Path) -> Result<std::fs::File> {
        open_private_file_impl(path, false, false, false)
    }

    /// Open an existing private file without following links or repairing its
    /// mode. Used for persisted TLS identity material: unsafe metadata fails
    /// closed instead of being silently adopted or changed during init.
    pub fn open_private_file_strict(path: &Path) -> Result<std::fs::File> {
        open_private_file_impl(path, false, false, true)
    }

    /// Open an existing regular file read-only without following symlinks,
    /// without accepting multi-link hardlinks (`st_nlink != 1`), and without
    /// mutating permissions or timestamps on the source directory or file.
    pub fn open_regular_single_link_readonly(path: &Path) -> Result<std::fs::File> {
        let name = path
            .file_name()
            .context("readonly file path has no filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, false)?;
        let c_name = CString::new(name.as_bytes()).context("filename contains NUL")?;
        let mut pre_stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                &mut pre_stat,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error())
                .context("inspect readonly file without following symlinks");
        }
        if pre_stat.st_mode & libc::S_IFMT != libc::S_IFREG {
            bail!("readonly file is not a regular file");
        }
        if pre_stat.st_uid != unsafe { libc::geteuid() } {
            bail!("readonly file is not owned by the current user");
        }
        if pre_stat.st_nlink != 1 {
            bail!(
                "readonly file must have exactly one directory link (st_nlink={})",
                pre_stat.st_nlink
            );
        }
        let fd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error())
                .context("open readonly file without following symlinks");
        }
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        let stat = stat_fd(&fd)?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG
            || stat.st_uid != unsafe { libc::geteuid() }
            || stat.st_nlink != 1
            || stat.st_dev != pre_stat.st_dev
            || stat.st_ino != pre_stat.st_ino
        {
            bail!("readonly file failed post-open regular/single-link verification");
        }
        Ok(std::fs::File::from(fd))
    }

    pub fn open_private_file_if_exists(path: &Path) -> Result<Option<std::fs::File>> {
        match open_private_file_impl(path, false, false, false) {
            Ok(file) => Ok(Some(file)),
            Err(error)
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                }) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub fn open_private_file_if_exists_strict(path: &Path) -> Result<Option<std::fs::File>> {
        match open_private_file_impl(path, false, false, true) {
            Ok(file) => Ok(Some(file)),
            Err(error)
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                }) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub fn create_private_file_new(path: &Path) -> Result<std::fs::File> {
        open_private_file_impl(path, true, true, false)
    }

    /// Open or create a descriptor-validated private file without following links.
    pub fn open_private_file_or_create(path: &Path) -> Result<std::fs::File> {
        open_private_file_impl(path, true, false, true)
    }

    pub fn secure_existing_file(path: &Path) -> Result<()> {
        drop(open_private_file_impl(path, false, false, false)?);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn pin_sqlite_entry_linux(
        dir: &OwnedFd,
        c_name: &CString,
        euid: libc::uid_t,
    ) -> Result<Option<(OwnedFd, libc::stat)>> {
        let mut pre_open_entry = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                &mut pre_open_entry,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(err).context("inspect SQLite directory entry before pin");
        }
        if pre_open_entry.st_mode & libc::S_IFMT != libc::S_IFREG {
            bail!("SQLite file is not a regular file");
        }
        if pre_open_entry.st_uid != euid {
            bail!("SQLite file is not owned by the current user");
        }
        if pre_open_entry.st_nlink != 1 {
            bail!(
                "SQLite file must have exactly one directory link (st_nlink={})",
                pre_open_entry.st_nlink
            );
        }

        let raw_fd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if raw_fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::NotFound {
                return Ok(None);
            }
            return Err(err).context("pin SQLite file inode without following symlinks");
        }
        let path_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let stat = stat_fd(&path_fd)?;
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG {
            bail!("SQLite file is not a regular file");
        }
        if stat.st_uid != euid {
            bail!("SQLite file is not owned by the current user");
        }
        if stat.st_nlink != 1 {
            bail!(
                "SQLite file must have exactly one directory link (st_nlink={})",
                stat.st_nlink
            );
        }
        if stat.st_dev != pre_open_entry.st_dev || stat.st_ino != pre_open_entry.st_ino {
            bail!("SQLite directory entry changed while pinning inode");
        }
        Ok(Some((path_fd, stat)))
    }

    /// Inspect an existing SQLite database without opening its data inode.
    /// Linux `O_PATH` pins metadata without creating a normal open file
    /// description, so closing this handle cannot release this process's
    /// POSIX record locks on an already-active SQLite connection. This is a
    /// metadata check inside the private-directory trust boundary, not an
    /// atomic defense against a hostile process running as the same UID.
    #[cfg(target_os = "linux")]
    pub fn inspect_private_regular_file_without_opening(path: &Path) -> Result<u64> {
        let name = path
            .file_name()
            .context("private file path has no filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, true)?;
        let c_name = CString::new(name.as_bytes()).context("filename contains NUL")?;
        let euid = unsafe { libc::geteuid() };
        let (_path_fd, stat) = pin_sqlite_entry_linux(&dir, &c_name, euid)?
            .ok_or_else(|| anyhow::anyhow!("private file does not exist"))?;
        if stat.st_mode & 0o077 != 0 {
            bail!("private file has group or other permissions; refusing to change it");
        }
        let len = u64::try_from(stat.st_size).context("private file has a negative size")?;
        if len == 0 {
            bail!("private file is empty");
        }
        Ok(len)
    }

    /// Other Unix VFS implementations lack Linux O_PATH semantics required to
    /// inspect a live SQLite inode without risking process-wide POSIX lock loss.
    #[cfg(not(target_os = "linux"))]
    pub fn inspect_private_regular_file_without_opening(_path: &Path) -> Result<u64> {
        bail!("safe resume metadata inspection without opening SQLite data is supported only on Linux")
    }

    #[cfg(target_os = "linux")]
    fn restrict_pinned_sqlite_fd_linux(
        dir: &OwnedFd,
        c_name: &CString,
        euid: libc::uid_t,
        path_fd: &OwnedFd,
        stat: &mut libc::stat,
    ) -> Result<()> {
        let mut entry_before = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                &mut entry_before,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error())
                .context("verify SQLite directory entry before chmod");
        }
        if entry_before.st_dev != stat.st_dev
            || entry_before.st_ino != stat.st_ino
            || entry_before.st_nlink != 1
        {
            bail!("SQLite directory entry changed or has multiple hardlinks before chmod");
        }
        let pre_chmod_stat = stat_fd(path_fd)?;
        if pre_chmod_stat.st_dev != stat.st_dev
            || pre_chmod_stat.st_ino != stat.st_ino
            || pre_chmod_stat.st_nlink != 1
        {
            bail!("pinned SQLite inode link count changed before chmod");
        }

        let proc_path = CString::new(format!("/proc/self/fd/{}", path_fd.as_raw_fd()))
            .context("proc fd path contains NUL")?;
        if unsafe { libc::chmod(proc_path.as_ptr(), PRIVATE_FILE_MODE) } != 0 {
            return Err(std::io::Error::last_os_error())
                .context("restrict pinned SQLite inode permissions");
        }
        let recheck = stat_fd(path_fd)?;
        if recheck.st_mode & libc::S_IFMT != libc::S_IFREG
            || recheck.st_uid != euid
            || recheck.st_nlink != 1
            || recheck.st_mode & 0o077 != 0
            || recheck.st_dev != stat.st_dev
            || recheck.st_ino != stat.st_ino
        {
            bail!("SQLite file permissions failed verification");
        }
        let mut entry_stat = unsafe { std::mem::zeroed::<libc::stat>() };
        if unsafe {
            libc::fstatat(
                dir.as_raw_fd(),
                c_name.as_ptr(),
                &mut entry_stat,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error())
                .context("recheck SQLite directory entry after chmod");
        }
        if entry_stat.st_dev != stat.st_dev
            || entry_stat.st_ino != stat.st_ino
            || entry_stat.st_nlink != 1
        {
            bail!("SQLite directory entry changed during permissions restriction");
        }
        *stat = recheck;
        Ok(())
    }

    pub fn secure_sqlite_files_with_identity(path: &Path) -> Result<SqliteFileIdentity> {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("SQLite database path has no valid filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, false)?;
        let euid = unsafe { libc::geteuid() };
        let mut identity = SqliteFileIdentity::default();

        for suffix in ["", "-wal", "-shm"] {
            let candidate = format!("{file_name}{suffix}");
            let c_name = CString::new(candidate.as_bytes()).context("filename contains NUL")?;
            #[cfg(target_os = "linux")]
            let maybe_inode = match pin_sqlite_entry_linux(&dir, &c_name, euid)? {
                Some((path_fd, mut stat)) => {
                    if stat.st_mode & 0o077 != 0 {
                        restrict_pinned_sqlite_fd_linux(&dir, &c_name, euid, &path_fd, &mut stat)?;
                    }
                    Some(inode_id_from_stat(&stat))
                }
                None if !suffix.is_empty() => None,
                None => {
                    return Err(std::io::Error::from(std::io::ErrorKind::NotFound))
                        .context("inspect SQLite database before open");
                }
            };
            #[cfg(not(target_os = "linux"))]
            let maybe_inode = match open_private_file_in_dir(&dir, &c_name, false, false, false) {
                Ok((file, inode)) => {
                    let _ = euid;
                    drop(file);
                    Some(inode)
                }
                Err(error)
                    if !suffix.is_empty()
                        && error.chain().any(|cause| {
                            cause
                                .downcast_ref::<std::io::Error>()
                                .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
                        }) =>
                {
                    None
                }
                Err(error) => return Err(error),
            };
            if let Some(inode) = maybe_inode {
                match suffix {
                    "" => identity.db = Some(inode),
                    "-wal" => identity.wal = Some(inode),
                    "-shm" => identity.shm = Some(inode),
                    _ => {}
                }
            }
        }
        Ok(identity)
    }

    pub fn verify_sqlite_files_match_identity(
        path: &Path,
        expected: &SqliteFileIdentity,
    ) -> Result<()> {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("SQLite database path has no valid filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, false)?;
        let euid = unsafe { libc::geteuid() };

        for suffix in ["", "-wal", "-shm"] {
            let candidate = format!("{file_name}{suffix}");
            let c_name = CString::new(candidate.as_bytes()).context("filename contains NUL")?;
            let expected_slot = match suffix {
                "" => expected.db,
                "-wal" => expected.wal,
                "-shm" => expected.shm,
                _ => None,
            };
            #[cfg(target_os = "linux")]
            let actual = pin_sqlite_entry_linux(&dir, &c_name, euid)?
                .map(|(_fd, st)| inode_id_from_stat(&st));
            #[cfg(not(target_os = "linux"))]
            let actual = {
                let mut st = unsafe { std::mem::zeroed::<libc::stat>() };
                if unsafe {
                    libc::fstatat(
                        dir.as_raw_fd(),
                        c_name.as_ptr(),
                        &mut st,
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::NotFound {
                        None
                    } else {
                        return Err(err).context("verify SQLite file before open");
                    }
                } else {
                    if st.st_mode & libc::S_IFMT != libc::S_IFREG
                        || st.st_uid != euid
                        || st.st_nlink != 1
                        || st.st_mode & 0o077 != 0
                    {
                        bail!("SQLite file metadata failed pre-open verification");
                    }
                    Some(inode_id_from_stat(&st))
                }
            };
            if actual != expected_slot {
                bail!("SQLite file inode changed between validation and database open");
            }
        }
        Ok(())
    }

    pub fn secure_sqlite_files(path: &Path) -> Result<()> {
        let _ = secure_sqlite_files_with_identity(path)?;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    struct OpenFdInfo {
        inode: SqliteInodeId,
        target: Vec<u8>,
    }

    #[cfg(target_os = "linux")]
    fn readlink_at(dir_fd: libc::c_int, entry_name: &CString) -> Option<Vec<u8>> {
        let mut buf = vec![0u8; 4096];
        let n = unsafe {
            libc::readlinkat(
                dir_fd,
                entry_name.as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_char>(),
                buf.len(),
            )
        };
        if n <= 0 {
            return None;
        }
        let n = n as usize;
        if n < buf.len() {
            buf.truncate(n);
            return Some(buf);
        }
        let mut big = vec![0u8; 16384];
        let m = unsafe {
            libc::readlinkat(
                dir_fd,
                entry_name.as_ptr(),
                big.as_mut_ptr().cast::<libc::c_char>(),
                big.len(),
            )
        };
        if m <= 0 || (m as usize) >= big.len() {
            return None;
        }
        big.truncate(m as usize);
        Some(big)
    }

    #[cfg(target_os = "linux")]
    fn collect_process_open_fds() -> Result<Vec<OpenFdInfo>> {
        let proc_fd_path = CString::new("/proc/self/fd").expect("static cstring");
        let dir_ptr = unsafe { libc::opendir(proc_fd_path.as_ptr()) };
        if dir_ptr.is_null() {
            return Err(std::io::Error::last_os_error()).context("open /proc/self/fd");
        }
        struct DirGuard(*mut libc::DIR);
        impl Drop for DirGuard {
            fn drop(&mut self) {
                unsafe { libc::closedir(self.0) };
            }
        }
        let guard = DirGuard(dir_ptr);
        let proc_dir_fd = unsafe { libc::dirfd(guard.0) };
        let mut out = Vec::new();
        loop {
            let entry = unsafe { libc::readdir(guard.0) };
            if entry.is_null() {
                break;
            }
            let name_c = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) };
            let name_bytes = name_c.to_bytes();
            if name_bytes == b"." || name_bytes == b".." {
                continue;
            }
            let Ok(fd_str) = std::str::from_utf8(name_bytes) else {
                continue;
            };
            let Ok(fd_num) = fd_str.parse::<libc::c_int>() else {
                continue;
            };
            if fd_num == proc_dir_fd {
                continue;
            }
            let fd_flags = unsafe { libc::fcntl(fd_num, libc::F_GETFL) };
            // Ignore O_PATH descriptors (including our own pinning descriptors or
            // concurrent inspect calls): only real open file handles prove an active
            // SQLite/file attachment in the current process.
            if fd_flags < 0 || (fd_flags & libc::O_PATH) != 0 {
                continue;
            }
            let Ok(c_name) = CString::new(name_bytes) else {
                continue;
            };
            let mut st = unsafe { std::mem::zeroed::<libc::stat>() };
            if unsafe { libc::fstatat(proc_dir_fd, c_name.as_ptr(), &mut st, 0) } != 0 {
                continue;
            }
            if st.st_mode & libc::S_IFMT != libc::S_IFREG {
                continue;
            }
            if let Some(target) = readlink_at(proc_dir_fd, &c_name) {
                out.push(OpenFdInfo {
                    inode: SqliteInodeId {
                        dev: st.st_dev as u64,
                        ino: st.st_ino as u64,
                    },
                    target,
                });
            }
        }
        Ok(out)
    }

    /// Verify and restrict SQLite database and sidecar permissions after SQLite
    /// has already opened the database, WITHOUT opening/closing a normal read/write
    /// file descriptor for those files. Closing a regular open descriptor on an
    /// active SQLite inode drops every POSIX `fcntl` advisory lock held by the
    /// process (including WAL `UNIX_SHM_DMS`), allowing external readers to
    /// truncate `-shm` (`SIGBUS`).
    ///
    /// On Linux, resolving each entry with `O_PATH | O_NOFOLLOW` pins the exact
    /// inode without following symlinks and without holding an open regular
    /// `struct file` (verified not to drop `fcntl` advisory locks on `close`),
    /// refuses any multi-link (`st_nlink > 1`) hardlink victims, verifies inode
    /// identity against both pre-open state and live `/proc/self/fd` entries when
    /// available, and restricts permissions strictly via `/proc/self/fd/<fd>`.
    pub fn secure_sqlite_files_post_open_with_identity(
        path: &Path,
        expected: Option<&SqliteFileIdentity>,
    ) -> Result<()> {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("SQLite database path has no valid filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, false)?;
        let euid = unsafe { libc::geteuid() };

        #[cfg(target_os = "linux")]
        let (canon_dir, open_fds) = {
            let dir_proc = CString::new(format!("/proc/self/fd/{}", dir.as_raw_fd()))
                .context("dir proc fd path contains NUL")?;
            let canon_dir = readlink_at(libc::AT_FDCWD, &dir_proc).ok_or_else(|| {
                anyhow::anyhow!("cannot resolve SQLite directory path via /proc/self/fd")
            })?;
            let open_fds = collect_process_open_fds()?;
            (canon_dir, open_fds)
        };

        for suffix in ["", "-wal", "-shm"] {
            let candidate = format!("{file_name}{suffix}");
            let c_name = CString::new(candidate.as_bytes()).context("filename contains NUL")?;
            let expected_slot = expected.and_then(|id| match suffix {
                "" => id.db,
                "-wal" => id.wal,
                "-shm" => id.shm,
                _ => None,
            });
            #[cfg(target_os = "linux")]
            {
                let mut target_path = canon_dir.clone();
                if target_path != b"/" {
                    target_path.push(b'/');
                }
                target_path.extend_from_slice(candidate.as_bytes());
                let mut deleted_path = target_path.clone();
                deleted_path.extend_from_slice(b" (deleted)");

                if open_fds.iter().any(|entry| entry.target == deleted_path) {
                    bail!("SQLite file on disk replaced an active unlinked descriptor");
                }

                let Some((path_fd, mut stat)) = pin_sqlite_entry_linux(&dir, &c_name, euid)? else {
                    if expected_slot.is_some()
                        || open_fds.iter().any(|entry| entry.target == target_path)
                    {
                        bail!("expected SQLite file vanished after open");
                    }
                    continue;
                };

                let actual_id = inode_id_from_stat(&stat);
                if let Some(exp_id) = expected_slot {
                    if actual_id != exp_id {
                        bail!("SQLite file inode changed since pre-open validation");
                    }
                }

                let matching_proc_fds: Vec<SqliteInodeId> = open_fds
                    .iter()
                    .filter(|entry| entry.target == target_path)
                    .map(|entry| entry.inode)
                    .collect();
                if matching_proc_fds.iter().any(|fd_id| *fd_id != actual_id) {
                    bail!("SQLite file inode on disk does not match open file descriptor");
                }
                if expected.is_some() {
                    if suffix.is_empty() && !open_fds.iter().any(|entry| entry.inode == actual_id) {
                        bail!("SQLite main database inode is not open in current process");
                    }
                    if !suffix.is_empty() && expected_slot.is_none() && matching_proc_fds.is_empty()
                    {
                        bail!("unexpected SQLite sidecar appeared on disk without open descriptor");
                    }
                }

                if stat.st_mode & 0o077 != 0 {
                    let live_fds = collect_process_open_fds()?;
                    if live_fds.iter().any(|entry| entry.target == deleted_path) {
                        bail!("SQLite file on disk replaced an active unlinked descriptor before chmod");
                    }
                    if live_fds
                        .iter()
                        .filter(|entry| entry.target == target_path)
                        .any(|entry| entry.inode != actual_id)
                    {
                        bail!("SQLite open descriptor changed before chmod");
                    }
                    let pinned_by_pre_open = expected_slot == Some(actual_id);
                    let held_open_by_process = live_fds
                        .iter()
                        .any(|entry| entry.target == target_path && entry.inode == actual_id);
                    if !pinned_by_pre_open && !held_open_by_process {
                        bail!("refusing post-open chmod on unpinned SQLite inode not held open by current process");
                    }
                    restrict_pinned_sqlite_fd_linux(&dir, &c_name, euid, &path_fd, &mut stat)?;
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let mut stat = unsafe { std::mem::zeroed::<libc::stat>() };
                if unsafe {
                    libc::fstatat(
                        dir.as_raw_fd(),
                        c_name.as_ptr(),
                        &mut stat,
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    let err = std::io::Error::last_os_error();
                    if err.kind() == std::io::ErrorKind::NotFound {
                        if expected_slot.is_some() {
                            bail!("expected SQLite file vanished after open");
                        }
                        continue;
                    }
                    return Err(err).context("inspect SQLite file without opening descriptor");
                }
                if stat.st_mode & libc::S_IFMT != libc::S_IFREG {
                    bail!("SQLite file is not a regular file");
                }
                if stat.st_uid != euid {
                    bail!("SQLite file is not owned by the current user");
                }
                if stat.st_nlink != 1 {
                    bail!(
                        "SQLite file must have exactly one directory link (st_nlink={})",
                        stat.st_nlink
                    );
                }
                if let Some(exp_id) = expected_slot {
                    let actual_id = SqliteInodeId {
                        dev: stat.st_dev as u64,
                        ino: stat.st_ino as u64,
                    };
                    if actual_id != exp_id {
                        bail!("SQLite file inode changed since pre-open validation");
                    }
                }
                if stat.st_mode & 0o077 != 0 {
                    if unsafe {
                        libc::fchmodat(
                            dir.as_raw_fd(),
                            c_name.as_ptr(),
                            PRIVATE_FILE_MODE,
                            libc::AT_SYMLINK_NOFOLLOW,
                        )
                    } != 0
                    {
                        return Err(std::io::Error::last_os_error()).context(
                            "restrict SQLite file permissions without following symlinks",
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub fn secure_sqlite_files_post_open(path: &Path) -> Result<()> {
        secure_sqlite_files_post_open_with_identity(path, None)
    }

    #[derive(Debug)]
    pub struct SqlitePinHandle {
        _fd: OwnedFd,
    }

    pub fn pin_sqlite_db_for_lease(
        path: &Path,
        expected: SqliteInodeId,
    ) -> Result<SqlitePinHandle> {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("SQLite database path has no valid filename")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = open_directory(parent, false)?;
        let c_name = CString::new(file_name.as_bytes()).context("filename contains NUL")?;
        let euid = unsafe { libc::geteuid() };
        #[cfg(target_os = "linux")]
        let (path_fd, stat) = pin_sqlite_entry_linux(&dir, &c_name, euid)?
            .ok_or_else(|| anyhow::anyhow!("SQLite database missing when pinning lease"))?;
        #[cfg(not(target_os = "linux"))]
        let (path_fd, stat) = {
            let (file, _) = open_private_file_in_dir(&dir, &c_name, false, false, false)?;
            let owned: OwnedFd = file.into();
            let st = stat_fd(&owned)?;
            let _ = euid;
            (owned, st)
        };
        let actual = inode_id_from_stat(&stat);
        if actual != expected {
            bail!("SQLite file inode changed before acquiring process lease");
        }
        Ok(SqlitePinHandle { _fd: path_fd })
    }
}

#[cfg(not(unix))]
mod imp {
    use super::*;

    #[derive(Debug)]
    pub struct SqlitePinHandle;

    pub fn pin_sqlite_db_for_lease(
        _path: &Path,
        _expected: SqliteInodeId,
    ) -> Result<SqlitePinHandle> {
        Ok(SqlitePinHandle)
    }

    pub fn ensure_private_directory(path: &Path) -> Result<()> {
        std::fs::create_dir_all(path)?;
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            bail!("private directory cannot be a symlink");
        }
        Ok(())
    }

    pub fn inspect_private_regular_file_without_opening(_path: &Path) -> Result<u64> {
        bail!("safe resume metadata inspection without opening SQLite data is supported only on Linux")
    }

    pub fn prepare_private_file(path: &Path) -> Result<()> {
        ensure_private_directory(path.parent().unwrap_or(Path::new(".")))?;
        if std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
            bail!("private file cannot be a symlink");
        }
        if !path.exists() {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?;
        }
        Ok(())
    }

    pub fn create_private_file_new(path: &Path) -> Result<std::fs::File> {
        ensure_private_directory(path.parent().unwrap_or(Path::new(".")))?;
        Ok(std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?)
    }

    pub fn open_private_file_or_create(path: &Path) -> Result<std::fs::File> {
        ensure_private_directory(path.parent().unwrap_or(Path::new(".")))?;
        if std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
            bail!("private file cannot be a symlink");
        }
        Ok(std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?)
    }

    pub fn open_private_file(_path: &Path) -> Result<std::fs::File> {
        secure_existing_file(_path)?;
        Ok(std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(_path)?)
    }

    pub fn open_private_file_strict(path: &Path) -> Result<std::fs::File> {
        secure_existing_file(path)?;
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.is_file() {
            bail!("private TLS file is not a regular file");
        }
        Ok(std::fs::OpenOptions::new().read(true).open(path)?)
    }

    pub fn open_regular_single_link_readonly(path: &Path) -> Result<std::fs::File> {
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            bail!("readonly file is not a regular file");
        }
        Ok(std::fs::OpenOptions::new().read(true).open(path)?)
    }

    pub fn open_private_file_if_exists(path: &Path) -> Result<Option<std::fs::File>> {
        if !path.exists() {
            if std::fs::symlink_metadata(path).is_ok() {
                bail!("private file cannot be a symlink");
            }
            return Ok(None);
        }
        open_private_file(path).map(Some)
    }

    pub fn open_private_file_if_exists_strict(path: &Path) -> Result<Option<std::fs::File>> {
        if !path.exists() {
            if std::fs::symlink_metadata(path).is_ok() {
                bail!("private TLS file cannot be a symlink");
            }
            return Ok(None);
        }
        open_private_file_strict(path).map(Some)
    }

    pub fn secure_existing_file(path: &Path) -> Result<()> {
        if std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink()) {
            bail!("private file cannot be a symlink");
        }
        Ok(())
    }

    pub fn secure_sqlite_files(path: &Path) -> Result<()> {
        secure_existing_file(path)?;
        for suffix in ["-wal", "-shm"] {
            secure_existing_file(&std::path::PathBuf::from(format!(
                "{}{}",
                path.display(),
                suffix
            )))?;
        }
        Ok(())
    }

    pub fn secure_sqlite_files_with_identity(path: &Path) -> Result<SqliteFileIdentity> {
        secure_sqlite_files(path)?;
        Ok(SqliteFileIdentity::default())
    }

    pub fn verify_sqlite_files_match_identity(
        path: &Path,
        _expected: &SqliteFileIdentity,
    ) -> Result<()> {
        secure_sqlite_files(path)
    }

    pub fn secure_sqlite_files_post_open_with_identity(
        path: &Path,
        _expected: Option<&SqliteFileIdentity>,
    ) -> Result<()> {
        secure_sqlite_files(path)
    }

    pub fn secure_sqlite_files_post_open(path: &Path) -> Result<()> {
        secure_sqlite_files(path)
    }
}

pub use imp::{
    create_private_file_new, ensure_private_directory,
    inspect_private_regular_file_without_opening, open_private_file, open_private_file_if_exists,
    open_private_file_if_exists_strict, open_private_file_or_create, open_private_file_strict,
    open_regular_single_link_readonly, prepare_private_file, secure_existing_file,
    secure_sqlite_files, secure_sqlite_files_post_open,
    secure_sqlite_files_post_open_with_identity, secure_sqlite_files_with_identity,
    verify_sqlite_files_match_identity,
};

pub fn open_secured_sqlite_connection<F>(
    path: &Path,
    init_sql: F,
) -> Result<SecuredSqliteConnection>
where
    F: FnOnce(&rusqlite::Connection) -> Result<()>,
{
    open_secured_sqlite_connection_with_hook(path, |_| Ok(()), init_sql)
}

#[doc(hidden)]
pub fn open_secured_sqlite_connection_with_hook<H, F>(
    path: &Path,
    pre_sqlite_open_hook: H,
    init_sql: F,
) -> Result<SecuredSqliteConnection>
where
    H: FnOnce(&SqliteFileIdentity) -> Result<()>,
    F: FnOnce(&rusqlite::Connection) -> Result<()>,
{
    prepare_private_file(path)?;
    let pre_open_ids = secure_sqlite_files_with_identity(path)?;
    let lease = acquire_sqlite_inode_lease(path, pre_open_ids.db.unwrap_or_default())?;
    verify_sqlite_files_match_identity(path, &pre_open_ids)?;
    // Revalidate after work that may yield or be controlled by another thread,
    // immediately before SQLite opens the path. This rejects the deterministic
    // replacement window before SQLite can open and close another live inode.
    pre_sqlite_open_hook(&pre_open_ids)?;
    verify_sqlite_files_match_identity(path, &pre_open_ids)?;
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
        | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX
        | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let conn = rusqlite::Connection::open_with_flags(path, flags)?;
    // Verify the opened descriptor's inode and directory state BEFORE executing any SQL
    // statement (no PRAGMA, schema creation, write, or WAL/SHM creation on swapped DBs).
    secure_sqlite_files_post_open_with_identity(path, Some(&pre_open_ids))?;
    init_sql(&conn)?;
    secure_sqlite_files_post_open_with_identity(path, Some(&pre_open_ids))?;
    Ok(SecuredSqliteConnection {
        conn,
        pre_open_ids,
        lease,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    #[test]
    fn private_directory_and_file_are_restricted_and_symlinks_rejected() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );

        let file = dir.join("state.db");
        prepare_private_file(&file).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        secure_existing_file(&file).unwrap();
        let metadata = std::fs::metadata(&file).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        assert_eq!(metadata.uid(), unsafe { libc::geteuid() });

        let target = dir.join("target");
        std::fs::write(&target, b"untouched").unwrap();
        let link = dir.join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(prepare_private_file(&link).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn resume_metadata_inspection_rejects_insecure_file_without_repairing_it() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let file = dir.join("state.db");
        std::fs::write(&file, b"preserve this database").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();

        let error = inspect_private_regular_file_without_opening(&file).unwrap_err();
        assert!(error.to_string().contains("group or other permissions"));
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o644,
            "inspection must fail without chmod or replacing the file"
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"preserve this database");

        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            inspect_private_regular_file_without_opening(&file).unwrap(),
            22
        );
    }

    #[test]
    fn rejects_symlinked_directory_component() {
        let root = tempfile::tempdir().unwrap();
        let actual = root.path().join("actual");
        std::fs::create_dir(&actual).unwrap();
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&actual, &alias).unwrap();
        assert!(ensure_private_directory(&alias.join("leaf")).is_err());
        assert!(!alias.join("leaf").exists());
    }

    #[test]
    fn repairs_existing_read_only_file_without_following_parent_traversal() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let file = dir.join("old-key.pem");
        std::fs::write(&file, b"private").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400)).unwrap();
        secure_existing_file(&file).unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(ensure_private_directory(&dir.join("../outside")).is_err());
    }

    #[test]
    fn rejects_sqlite_sidecar_symlink_before_database_open() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db = dir.join("state.db");
        prepare_private_file(&db).unwrap();
        let target = dir.join("target");
        std::fs::write(&target, b"untouched").unwrap();
        std::os::unix::fs::symlink(&target, dir.join("state.db-wal")).unwrap();
        assert!(secure_sqlite_files(&db).is_err());
        assert_eq!(std::fs::read(target).unwrap(), b"untouched");
    }

    #[test]
    fn never_changes_root_or_shared_tmp_permissions() {
        let root_mode = std::fs::metadata("/").unwrap().permissions().mode() & 0o7777;
        assert!(ensure_private_directory(Path::new("/")).is_err());
        assert_eq!(
            std::fs::metadata("/").unwrap().permissions().mode() & 0o7777,
            root_mode
        );

        let tmp_mode = std::fs::metadata("/tmp").unwrap().permissions().mode() & 0o7777;
        assert!(ensure_private_directory(Path::new("/tmp")).is_err());
        assert_eq!(
            std::fs::metadata("/tmp").unwrap().permissions().mode() & 0o7777,
            tmp_mode
        );
    }

    #[test]
    fn refuses_to_chmod_an_existing_non_private_directory() {
        let root = tempfile::tempdir().unwrap();
        let shared = root.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(ensure_private_directory(&shared).is_err());
        assert_eq!(
            std::fs::metadata(&shared).unwrap().permissions().mode() & 0o777,
            0o755
        );
    }

    #[test]
    fn post_open_hardening_rejects_symlinks_without_modifying_target_or_dropping_fcntl_locks() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db = dir.join("state.db");
        let shm = dir.join("state.db-shm");
        prepare_private_file(&db).unwrap();
        prepare_private_file(&shm).unwrap();
        std::fs::write(&shm, vec![0u8; 32]).unwrap();
        std::fs::set_permissions(&shm, std::fs::Permissions::from_mode(0o644)).unwrap();

        // Hold an advisory POSIX fcntl lock on state.db-shm, run post-open hardening,
        // and verify via a forked child process (F_GETLK) that the lock survived.
        let c_shm = CString::new(shm.as_os_str().as_bytes()).unwrap();
        let lock_fd = unsafe { libc::open(c_shm.as_ptr(), libc::O_RDWR) };
        assert!(lock_fd >= 0);
        let fl = libc::flock {
            l_type: libc::F_WRLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 1,
            l_pid: 0,
        };
        assert_eq!(unsafe { libc::fcntl(lock_fd, libc::F_SETLK, &fl) }, 0);

        secure_sqlite_files_post_open(&db).unwrap();
        assert_eq!(
            std::fs::metadata(&shm).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            let child_fd = unsafe { libc::open(c_shm.as_ptr(), libc::O_RDWR) };
            let mut chk = libc::flock {
                l_type: libc::F_WRLCK as libc::c_short,
                l_whence: libc::SEEK_SET as libc::c_short,
                l_start: 0,
                l_len: 1,
                l_pid: 0,
            };
            let rc = unsafe { libc::fcntl(child_fd, libc::F_GETLK, &mut chk) };
            let ok = rc == 0 && chk.l_type == libc::F_WRLCK as libc::c_short;
            unsafe { libc::_exit(if ok { 0 } else { 1 }) };
        }
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
        unsafe { libc::close(lock_fd) };

        // Symlink swap on -wal must fail closed without touching target permissions.
        let victim = root.path().join("victim");
        std::fs::write(&victim, b"secret-victim").unwrap();
        std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o644)).unwrap();
        let wal = dir.join("state.db-wal");
        std::os::unix::fs::symlink(&victim, &wal).unwrap();
        assert!(secure_sqlite_files_post_open(&db).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }

    #[test]
    fn post_open_hardening_survives_concurrent_symlink_and_hardlink_swap_without_chmoding_victim() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db = dir.join("state.db");
        let staging_wal = dir.join("staging-wal");
        let wal = dir.join("state.db-wal");
        let victim_sym = root.path().join("victim-symlink-target");
        let victim_hl = root.path().join("victim-hardlink-target");
        prepare_private_file(&db).unwrap();
        std::fs::write(&victim_sym, b"victim-sym-bytes").unwrap();
        std::fs::write(&victim_hl, b"victim-hl-bytes").unwrap();
        std::fs::set_permissions(&victim_sym, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&victim_hl, std::fs::Permissions::from_mode(0o644)).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_swap = Arc::clone(&stop);
        let staging_wal_c = staging_wal.clone();
        let wal_c = wal.clone();
        let victim_sym_c = victim_sym.clone();
        let victim_hl_c = victim_hl.clone();
        let swapper = std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop_swap.load(Ordering::Relaxed) {
                match i % 3 {
                    0 => {
                        let _ = std::fs::write(&staging_wal_c, b"wal-bytes");
                        let _ = std::fs::set_permissions(
                            &staging_wal_c,
                            std::fs::Permissions::from_mode(0o644),
                        );
                        let _ = std::fs::rename(&staging_wal_c, &wal_c);
                    }
                    1 => {
                        let _ = std::fs::remove_file(&wal_c);
                        let _ = std::os::unix::fs::symlink(&victim_sym_c, &wal_c);
                    }
                    _ => {
                        let _ = std::fs::remove_file(&wal_c);
                        let _ = std::fs::hard_link(&victim_hl_c, &wal_c);
                    }
                }
                i += 1;
            }
        });

        for _ in 0..1000 {
            let _ = secure_sqlite_files_post_open(&db);
            assert_eq!(
                std::fs::metadata(&victim_sym).unwrap().permissions().mode() & 0o777,
                0o644,
                "symlink swap must never chmod victim target"
            );
            assert_eq!(
                std::fs::metadata(&victim_hl).unwrap().permissions().mode() & 0o777,
                0o644,
                "hardlink swap must never chmod victim target"
            );
        }
        stop.store(true, Ordering::Relaxed);
        swapper.join().unwrap();
    }

    #[test]
    fn rejects_hardlink_victims_pre_and_post_open_without_changing_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();

        // 1. Pre-open prepare/open/secure_sqlite_files reject multi-link files.
        let victim = root.path().join("victim");
        std::fs::write(&victim, b"untouched-victim").unwrap();
        std::fs::set_permissions(&victim, std::fs::Permissions::from_mode(0o644)).unwrap();

        let hardlinked_db = dir.join("hl.db");
        std::fs::hard_link(&victim, &hardlinked_db).unwrap();
        assert!(prepare_private_file(&hardlinked_db).is_err());
        assert!(open_private_file(&hardlinked_db).is_err());
        assert!(open_private_file_strict(&hardlinked_db).is_err());
        assert!(secure_sqlite_files(&hardlinked_db).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );

        // 2. Pre-open & post-open reject hardlinked -wal / -shm sidecars even if mode is 0600 or 0644.
        let db = dir.join("state.db");
        prepare_private_file(&db).unwrap();
        let wal = dir.join("state.db-wal");
        std::fs::hard_link(&victim, &wal).unwrap();
        assert!(secure_sqlite_files(&db).is_err());
        assert!(secure_sqlite_files_post_open(&db).is_err());
        assert_eq!(
            std::fs::metadata(&victim).unwrap().permissions().mode() & 0o777,
            0o644
        );
        std::fs::remove_file(&wal).unwrap();

        let victim_0600 = root.path().join("victim-0600");
        std::fs::write(&victim_0600, b"secret-0600").unwrap();
        std::fs::set_permissions(&victim_0600, std::fs::Permissions::from_mode(0o600)).unwrap();
        let shm = dir.join("state.db-shm");
        std::fs::hard_link(&victim_0600, &shm).unwrap();
        assert!(secure_sqlite_files(&db).is_err());
        assert!(secure_sqlite_files_post_open(&db).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn post_open_hardening_survives_cross_process_symlink_and_hardlink_swap_and_keeps_locks() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        if let Ok(mode) = std::env::var("SPARROW_TEST_CHILD_ROLE") {
            match mode.as_str() {
                "swapper" => {
                    let wal = std::path::PathBuf::from(std::env::var("SPARROW_TEST_WAL").unwrap());
                    let staging_wal =
                        std::path::PathBuf::from(std::env::var("SPARROW_TEST_STAGING").unwrap());
                    let victim_sym =
                        std::path::PathBuf::from(std::env::var("SPARROW_TEST_VSYM").unwrap());
                    let victim_hl =
                        std::path::PathBuf::from(std::env::var("SPARROW_TEST_VHL").unwrap());
                    let stop_flag =
                        std::path::PathBuf::from(std::env::var("SPARROW_TEST_STOP").unwrap());
                    let mut i = 0u64;
                    while !stop_flag.exists() {
                        match i % 3 {
                            0 => {
                                let _ = std::fs::write(&staging_wal, b"wal-bytes");
                                let _ = std::fs::set_permissions(
                                    &staging_wal,
                                    std::fs::Permissions::from_mode(0o644),
                                );
                                let _ = std::fs::rename(&staging_wal, &wal);
                            }
                            1 => {
                                let _ = std::fs::remove_file(&wal);
                                let _ = std::os::unix::fs::symlink(&victim_sym, &wal);
                            }
                            _ => {
                                let _ = std::fs::remove_file(&wal);
                                let _ = std::fs::hard_link(&victim_hl, &wal);
                            }
                        }
                        i += 1;
                    }
                    return;
                }
                "check_lock" => {
                    let shm = std::path::PathBuf::from(std::env::var("SPARROW_TEST_SHM").unwrap());
                    let c_shm = CString::new(shm.as_os_str().as_bytes()).unwrap();
                    let child_fd =
                        unsafe { libc::open(c_shm.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
                    assert!(child_fd >= 0);
                    let mut chk = libc::flock {
                        l_type: libc::F_WRLCK as libc::c_short,
                        l_whence: libc::SEEK_SET as libc::c_short,
                        l_start: 0,
                        l_len: 1,
                        l_pid: 0,
                    };
                    let rc = unsafe { libc::fcntl(child_fd, libc::F_GETLK, &mut chk) };
                    unsafe { libc::close(child_fd) };
                    assert_eq!(rc, 0);
                    assert_eq!(chk.l_type, libc::F_WRLCK as libc::c_short);
                    return;
                }
                other => panic!("unexpected child role {other}"),
            }
        }

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db = dir.join("state.db");
        let shm = dir.join("state.db-shm");
        let wal = dir.join("state.db-wal");
        let staging_wal = dir.join("staging-wal");
        let victim_sym = root.path().join("victim-sym");
        let victim_hl = root.path().join("victim-hl");
        prepare_private_file(&db).unwrap();
        prepare_private_file(&shm).unwrap();
        std::fs::write(&victim_sym, b"victim-sym").unwrap();
        std::fs::write(&victim_hl, b"victim-hl").unwrap();
        std::fs::set_permissions(&victim_sym, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&victim_hl, std::fs::Permissions::from_mode(0o644)).unwrap();

        // Hold POSIX fcntl write lock on -shm in parent while a child Linux process
        // continuously swaps -wal between regular files, symlinks, and hardlinks.
        let c_shm = CString::new(shm.as_os_str().as_bytes()).unwrap();
        let lock_fd = unsafe { libc::open(c_shm.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
        assert!(lock_fd >= 0);
        let lk = libc::flock {
            l_type: libc::F_WRLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 1,
            l_pid: 0,
        };
        assert_eq!(unsafe { libc::fcntl(lock_fd, libc::F_SETLK, &lk) }, 0);

        let stop_flag = root.path().join("stop");
        let exe = std::env::current_exe().unwrap();
        let mut swap_child = std::process::Command::new(&exe)
            .args([
                "--exact",
                "secure_fs::tests::post_open_hardening_survives_cross_process_symlink_and_hardlink_swap_and_keeps_locks",
            ])
            .env("SPARROW_TEST_CHILD_ROLE", "swapper")
            .env("SPARROW_TEST_WAL", &wal)
            .env("SPARROW_TEST_STAGING", &staging_wal)
            .env("SPARROW_TEST_VSYM", &victim_sym)
            .env("SPARROW_TEST_VHL", &victim_hl)
            .env("SPARROW_TEST_STOP", &stop_flag)
            .spawn()
            .unwrap();

        for _ in 0..800 {
            let _ = std::fs::set_permissions(&shm, std::fs::Permissions::from_mode(0o644));
            let _ = secure_sqlite_files_post_open(&db);
            assert_eq!(
                std::fs::metadata(&victim_sym).unwrap().permissions().mode() & 0o777,
                0o644,
                "cross-process symlink swap must never chmod victim"
            );
            assert_eq!(
                std::fs::metadata(&victim_hl).unwrap().permissions().mode() & 0o777,
                0o644,
                "cross-process hardlink swap must never chmod victim"
            );
        }

        std::fs::write(&stop_flag, b"stop").unwrap();
        let swap_status = swap_child.wait().unwrap();
        assert!(swap_status.success());

        // Clean up -wal and confirm -shm retains 0600 + POSIX fcntl lock in a distinct Linux child process.
        let _ = std::fs::remove_file(&wal);
        secure_sqlite_files_post_open(&db).unwrap();
        assert_eq!(
            std::fs::metadata(&shm).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let check_status = std::process::Command::new(&exe)
            .args([
                "--exact",
                "secure_fs::tests::post_open_hardening_survives_cross_process_symlink_and_hardlink_swap_and_keeps_locks",
            ])
            .env("SPARROW_TEST_CHILD_ROLE", "check_lock")
            .env("SPARROW_TEST_SHM", &shm)
            .status()
            .unwrap();
        assert!(check_status.success());
        unsafe { libc::close(lock_fd) };
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pre_open_hardening_preserves_active_process_wal_locks_via_opath() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db = dir.join("state.db");
        let shm = dir.join("state.db-shm");
        prepare_private_file(&db).unwrap();
        prepare_private_file(&shm).unwrap();

        let c_shm = CString::new(shm.as_os_str().as_bytes()).unwrap();
        let lock_fd = unsafe { libc::open(c_shm.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
        assert!(lock_fd >= 0);
        let lk = libc::flock {
            l_type: libc::F_WRLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 1,
            l_pid: 0,
        };
        assert_eq!(unsafe { libc::fcntl(lock_fd, libc::F_SETLK, &lk) }, 0);

        // Pre-open hardening with active lock in the same process must repair 0644 -> 0600
        // without opening/closing normal descriptors or dropping POSIX fcntl locks.
        std::fs::set_permissions(&shm, std::fs::Permissions::from_mode(0o644)).unwrap();
        prepare_private_file(&db).unwrap();
        let ids = secure_sqlite_files_with_identity(&db).unwrap();
        assert!(ids.db.is_some());
        assert!(ids.shm.is_some());
        assert_eq!(
            std::fs::metadata(&shm).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let exe = std::env::current_exe().unwrap();
        let check_status = std::process::Command::new(&exe)
            .args([
                "--exact",
                "secure_fs::tests::post_open_hardening_survives_cross_process_symlink_and_hardlink_swap_and_keeps_locks",
            ])
            .env("SPARROW_TEST_CHILD_ROLE", "check_lock")
            .env("SPARROW_TEST_SHM", &shm)
            .status()
            .unwrap();
        assert!(check_status.success());
        unsafe { libc::close(lock_fd) };
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn open_secured_sqlite_connection_rejects_barrier_swap_without_mutating_victim_or_creating_sidecars(
    ) {
        use sha2::{Digest, Sha256};
        use std::os::unix::fs::PermissionsExt;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Barrier,
        };

        fn build_victim_db(path: &Path) -> Vec<u8> {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.execute_batch(
                "CREATE TABLE victim_tbl (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
                 INSERT INTO victim_tbl (id, label) VALUES (1, 'untouched');",
            )
            .unwrap();
            drop(conn);
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
            Sha256::digest(std::fs::read(path).unwrap()).to_vec()
        }

        fn assert_victim_unmodified(path: &Path, expected_digest: &[u8]) {
            let bytes = std::fs::read(path).unwrap();
            assert_eq!(Sha256::digest(&bytes).as_slice(), expected_digest);
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o644
            );
            for suffix in ["-wal", "-shm", "-journal"] {
                let sidecar = std::path::PathBuf::from(format!("{}{suffix}", path.display()));
                assert!(
                    std::fs::symlink_metadata(&sidecar).is_err(),
                    "victim sidecar {} must not be created",
                    sidecar.display()
                );
            }
            let conn = rusqlite::Connection::open_with_flags(
                path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let tables: Vec<String> = conn
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<std::result::Result<_, _>>()
                .unwrap();
            assert_eq!(tables, vec!["victim_tbl".to_string()]);
            let count: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM victim_tbl WHERE label='untouched'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, 1);
        }

        // Case A (symlink swap) & Case B (hardlink swap) & Case C (regular DB rename swap)
        for mode in ["symlink", "hardlink", "rename_regular"] {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("private");
            ensure_private_directory(&dir).unwrap();
            let db_path = dir.join("state.db");
            let victim_path = root.path().join("victim.db");
            let expected_digest = build_victim_db(&victim_path);
            let staged_victim = dir.join("swapped-regular-victim.db");
            if mode == "rename_regular" {
                std::fs::copy(&victim_path, &staged_victim).unwrap();
                std::fs::set_permissions(&staged_victim, std::fs::Permissions::from_mode(0o644))
                    .unwrap();
            }

            let barrier_ready = Arc::new(Barrier::new(2));
            let barrier_done = Arc::new(Barrier::new(2));
            let b1 = Arc::clone(&barrier_ready);
            let b2 = Arc::clone(&barrier_done);
            let db_clone = db_path.clone();
            let victim_clone = victim_path.clone();
            let staged_clone = staged_victim.clone();
            let mode_s = mode.to_string();

            let swapper = std::thread::spawn(move || {
                b1.wait();
                match mode_s.as_str() {
                    "symlink" => {
                        std::fs::remove_file(&db_clone).unwrap();
                        std::os::unix::fs::symlink(&victim_clone, &db_clone).unwrap();
                    }
                    "hardlink" => {
                        std::fs::remove_file(&db_clone).unwrap();
                        std::fs::hard_link(&victim_clone, &db_clone).unwrap();
                    }
                    "rename_regular" => {
                        std::fs::rename(&staged_clone, &db_clone).unwrap();
                    }
                    _ => unreachable!(),
                }
                b2.wait();
            });

            let init_ran = Arc::new(AtomicBool::new(false));
            let init_ran_c = Arc::clone(&init_ran);
            let res = open_secured_sqlite_connection_with_hook(
                &db_path,
                |_| {
                    barrier_ready.wait();
                    barrier_done.wait();
                    Ok(())
                },
                |conn| {
                    init_ran_c.store(true, Ordering::SeqCst);
                    conn.execute_batch(
                        "PRAGMA journal_mode=WAL; CREATE TABLE attacker_write (id INTEGER PRIMARY KEY);",
                    )?;
                    Ok(())
                },
            );
            swapper.join().unwrap();

            assert!(res.is_err(), "{mode} barrier swap must fail closed");
            assert!(
                !init_ran.load(Ordering::SeqCst),
                "{mode}: no SQL write or PRAGMA may run before identity check"
            );
            if mode == "rename_regular" {
                assert_victim_unmodified(&db_path, &expected_digest);
            } else {
                assert_victim_unmodified(&victim_path, &expected_digest);
            }
            for suffix in ["-wal", "-shm", "-journal"] {
                let sidecar = std::path::PathBuf::from(format!("{}{suffix}", db_path.display()));
                assert!(
                    std::fs::symlink_metadata(&sidecar).is_err(),
                    "{mode}: db sidecar {} must not be created",
                    sidecar.display()
                );
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn replacement_open_victim_keeps_external_process_lock_intact() {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        if std::env::var("SPARROW_TEST_CHILD_ROLE").as_deref() == Ok("check_victim_lock") {
            let db = std::path::PathBuf::from(std::env::var("SPARROW_TEST_LOCK_DB").unwrap());
            let c_db = CString::new(db.as_os_str().as_bytes()).unwrap();
            let fd = unsafe { libc::open(c_db.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
            assert!(fd >= 0, "external checker must open the replaced victim");
            let mut check = libc::flock {
                l_type: libc::F_WRLCK as libc::c_short,
                l_whence: libc::SEEK_SET as libc::c_short,
                l_start: 0,
                l_len: 1,
                l_pid: 0,
            };
            let rc = unsafe { libc::fcntl(fd, libc::F_GETLK, &mut check) };
            unsafe { libc::close(fd) };
            assert_eq!(rc, 0);
            assert_eq!(check.l_type, libc::F_WRLCK as libc::c_short);
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db_path = dir.join("state.db");
        let victim_path = dir.join("victim.db");
        prepare_private_file(&db_path).unwrap();
        let victim_conn = rusqlite::Connection::open(&victim_path).unwrap();
        victim_conn
            .execute_batch(
                "CREATE TABLE victim_tbl (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
                 INSERT INTO victim_tbl (label) VALUES ('still-open');",
            )
            .unwrap();
        std::fs::set_permissions(&victim_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        // POSIX locks are process-associated: closing any regular descriptor
        // for this already-open SQLite victim would drop this independently
        // verified lock, even though the original connection remains alive.
        let c_victim = CString::new(victim_path.as_os_str().as_bytes()).unwrap();
        let lock_fd = unsafe { libc::open(c_victim.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };
        assert!(lock_fd >= 0);
        let lock = libc::flock {
            l_type: libc::F_WRLCK as libc::c_short,
            l_whence: libc::SEEK_SET as libc::c_short,
            l_start: 0,
            l_len: 1,
            l_pid: 0,
        };
        assert_eq!(unsafe { libc::fcntl(lock_fd, libc::F_SETLK, &lock) }, 0);

        let checker = |path: &Path| {
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "secure_fs::tests::replacement_open_victim_keeps_external_process_lock_intact",
                ])
                .env("SPARROW_TEST_CHILD_ROLE", "check_victim_lock")
                .env("SPARROW_TEST_LOCK_DB", path)
                .status()
                .unwrap()
        };

        // Confirm the external process observes the victim's lock before the
        // deterministic replacement, so a later success proves it was kept.
        assert!(checker(&victim_path).success());
        let result = open_secured_sqlite_connection_with_hook(
            &db_path,
            |_| {
                std::fs::rename(&victim_path, &db_path)?;
                Ok(())
            },
            |_| panic!("SQLite initialization must not run for the substituted path"),
        );
        assert!(result.is_err(), "replacement must fail closed");
        assert!(
            checker(&db_path).success(),
            "external process must still see victim lock"
        );

        assert_eq!(
            std::fs::metadata(&db_path).unwrap().permissions().mode() & 0o777,
            0o600,
            "substituted victim permissions must remain unchanged"
        );
        for suffix in ["-wal", "-shm", "-journal"] {
            let sidecar = std::path::PathBuf::from(format!("{}{suffix}", db_path.display()));
            assert!(
                std::fs::symlink_metadata(&sidecar).is_err(),
                "rejected replacement must not create SQLite sidecar {}",
                sidecar.display()
            );
        }
        // Keep the SQLite victim connection alive through the external lock
        // check; querying it here would itself open/close a descriptor and
        // exercise the same process-associated lock behavior under test.
        unsafe { libc::close(lock_fd) };
        drop(victim_conn);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn open_secured_sqlite_connection_rejects_duplicate_in_process_open_without_dropping_wal_locks()
    {
        use std::os::unix::fs::PermissionsExt;

        if let Ok(child_db) = std::env::var("SPARROW_TEST_SECURED_RO_DB") {
            let conn = rusqlite::Connection::open_with_flags(
                &child_db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .unwrap();
            let count: i64 = conn
                .query_row("SELECT COUNT(*) FROM items WHERE v='ok'", [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 1);
            return;
        }

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("private");
        ensure_private_directory(&dir).unwrap();
        let db_path = dir.join("state.db");
        let shm_path = dir.join("state.db-shm");

        let first = open_secured_sqlite_connection(&db_path, |conn| {
            conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 CREATE TABLE items (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                 INSERT INTO items (id, v) VALUES (1, 'ok');",
            )?;
            Ok(())
        })
        .unwrap();
        let shm_len_before = std::fs::metadata(&shm_path).unwrap().len();
        assert!(shm_len_before >= 32_768);

        // Second concurrent in-process open must fail closed without closing/dropping first WAL locks.
        assert!(open_secured_sqlite_connection(&db_path, |_| Ok(())).is_err());

        // External Linux OS reader process must still see intact WAL/SHM locks (no truncation).
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "secure_fs::tests::open_secured_sqlite_connection_rejects_duplicate_in_process_open_without_dropping_wal_locks",
            ])
            .env("SPARROW_TEST_SECURED_RO_DB", &db_path)
            .status()
            .unwrap();
        assert!(status.success());
        assert!(std::fs::metadata(&shm_path).unwrap().len() >= 32_768);
        assert_eq!(
            std::fs::metadata(&shm_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        first
            .conn
            .execute("INSERT INTO items (id, v) VALUES (2, 'still-alive')", [])
            .unwrap();
        drop(first);

        // Reopening after first handle cleanly drops succeeds.
        let reopened = open_secured_sqlite_connection(&db_path, |conn| {
            conn.execute_batch("PRAGMA journal_mode=WAL;")?;
            Ok(())
        })
        .unwrap();
        let count: i64 = reopened
            .conn
            .query_row("SELECT COUNT(*) FROM items", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }
}
