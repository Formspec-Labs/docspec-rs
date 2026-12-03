//! Symlink-refusing (`O_NOFOLLOW` / `openat`) path and tree custody verification.
//!
//! Checking `symlink_metadata(path)` and then opening `path` creates a check-then-use
//! race, and checking only the final leaf misses symlinked parent directories below
//! the custody root. Helpers here refuse symlinks and special files atomically using
//! `O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`, `fstat` regular-file checks, and
//! descriptor-anchored `openat(O_DIRECTORY | O_NOFOLLOW)` traversal below a caller's
//! root directory (while permitting the root boundary itself to live under a system
//! link such as `/tmp` on macOS).
// Rust guideline compliant 2026-02-21

use crate::{Error, Result};
#[cfg(any(not(unix), test))]
use std::fs;
use std::{
    fs::File,
    io::Read,
    path::{Component, Path},
};

/// Maximum subdirectory depth traversed by [`verify_tree_no_symlinks`].
///
/// Bounds both open directory descriptors (at most `MAX_CUSTODY_TREE_DEPTH + 1`)
/// and call stack depth against pathological directory trees.
pub const MAX_CUSTODY_TREE_DEPTH: usize = 128;

/// Summary returned after verifying a directory tree contains no symlinks or special files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TreeCustodyReport {
    /// Number of verified non-symlink subdirectories beneath the root.
    pub directories_checked: usize,
    /// Number of verified non-symlink regular files beneath the root.
    pub regular_files_checked: usize,
}

/// Opens a regular file without following a symlink at its final component.
///
/// On Unix, opens atomically with `O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`,
/// checks `fstat` for a regular file (so FIFOs never hang), and clears `O_NONBLOCK`
/// before returning the handle.
///
/// # Errors
/// Returns an `invalid_path` refusal if `path` is a symlink or non-regular file,
/// or an `io` error if the path does not exist or cannot be opened.
pub fn open_regular_file_nofollow(path: impl AsRef<Path>) -> Result<File> {
    open_regular_file_nofollow_inner(path.as_ref())
}

/// Opens a regular file without following symlinks, returning `Ok(None)` when absent.
///
/// # Errors
/// Returns an `invalid_path` refusal if `path` is a symlink or non-regular file,
/// or an `io` error for non-`NotFound` filesystem failures.
pub fn open_regular_file_nofollow_if_present(path: impl AsRef<Path>) -> Result<Option<File>> {
    match open_regular_file_nofollow_inner(path.as_ref()) {
        Ok(file) => Ok(Some(file)),
        Err(error) if is_not_found(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Reads bounded bytes from a single `O_NOFOLLOW`-opened regular file.
///
/// # Errors
/// Returns `invalid_path` for symlinks or non-regular files, `metadata_capacity`
/// if the file exceeds `limit` bytes, or `io` on read failures.
pub fn read_regular_file_nofollow_bounded(path: impl AsRef<Path>, limit: usize) -> Result<Vec<u8>> {
    let file = open_regular_file_nofollow(path)?;
    read_opened_file_bounded(file, limit)
}

/// Opens a regular file strictly beneath `root` using descriptor-anchored `O_NOFOLLOW` descent.
///
/// `root` itself must be an absolute existing directory and may traverse symlinks
/// above or at the root boundary (such as `/tmp` on macOS). Every path component
/// strictly below `root` must be a normal component with no `.` or `..`, and is
/// opened relative to its parent directory descriptor with `O_NOFOLLOW`.
///
/// # Errors
/// Returns `invalid_path` if `root` is not absolute, `path` escapes `root`, any
/// component below `root` is a symlink or wrong file type, or `io` on OS failures.
pub fn open_owned_regular_file(root: impl AsRef<Path>, path: impl AsRef<Path>) -> Result<File> {
    open_owned_regular_file_inner(root.as_ref(), path.as_ref())
}

/// Opens a regular file strictly beneath `root`, returning `Ok(None)` when absent.
///
/// # Errors
/// Returns `invalid_path` if `path` escapes `root` or traverses a symlink or non-regular file,
/// or `io` for non-`NotFound` filesystem failures.
pub fn open_owned_regular_file_if_present(
    root: impl AsRef<Path>,
    path: impl AsRef<Path>,
) -> Result<Option<File>> {
    match open_owned_regular_file_inner(root.as_ref(), path.as_ref()) {
        Ok(file) => Ok(Some(file)),
        Err(error) if is_not_found(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Reads bounded bytes from a regular file strictly beneath `root` via anchored descent.
///
/// # Errors
/// Returns `invalid_path` on containment or symlink violations, `metadata_capacity`
/// when the file exceeds `limit` bytes, or `io` on read failures.
pub fn read_owned_regular_file_bounded(
    root: impl AsRef<Path>,
    path: impl AsRef<Path>,
    limit: usize,
) -> Result<Vec<u8>> {
    let file = open_owned_regular_file(root, path)?;
    read_opened_file_bounded(file, limit)
}

/// Verifies `path` is a regular non-symlink file strictly beneath `root` with no symlink ancestors below `root`.
///
/// # Errors
/// Returns `invalid_path` if containment or symlink checks fail, or `io` if missing/unreadable.
pub fn verify_owned_regular_file(root: impl AsRef<Path>, path: impl AsRef<Path>) -> Result<()> {
    open_owned_regular_file(root, path).map(|_| ())
}

/// Verifies `path` equals `root` or is a directory strictly beneath `root` with no symlink components below `root`.
///
/// # Errors
/// Returns `invalid_path` if `path` escapes `root` or traverses a symlink or non-directory,
/// or `io` if missing/unreadable.
pub fn verify_owned_directory(root: impl AsRef<Path>, path: impl AsRef<Path>) -> Result<()> {
    verify_owned_directory_inner(root.as_ref(), path.as_ref())
}

/// Descriptor-anchored handle to a verified directory strictly at or beneath a custody root.
///
/// On Unix, all entry inspection, unlinking, and fsync operations execute relative to the
/// held directory file descriptor rather than re-resolving pathnames.
pub(crate) struct OwnedDir {
    #[cfg(unix)]
    fd: rustix::fd::OwnedFd,
    #[cfg(not(unix))]
    path: std::path::PathBuf,
}

impl OwnedDir {
    /// Opens `root` itself once as an anchored directory handle.
    ///
    /// Permits symlinks above or at `root` (such as `/tmp` on macOS) at open time,
    /// and retains the opened directory descriptor so subsequent relative operations
    /// cannot be redirected if the root pathname is later swapped.
    ///
    /// # Errors
    /// Returns `invalid_path` if `root` is not an absolute directory, or `io` on OS errors.
    pub(crate) fn open_root(root: &Path) -> Result<Self> {
        if !root.is_absolute() {
            return Err(invalid_path("custody root must be an absolute path"));
        }
        #[cfg(unix)]
        {
            Ok(Self {
                fd: open_root_dir(root)?,
            })
        }
        #[cfg(not(unix))]
        {
            let meta = fs::metadata(root)?;
            if !meta.is_dir() {
                return Err(invalid_path(format!(
                    "custody root is not a directory: {}",
                    root.display()
                )));
            }
            Ok(Self {
                path: root.to_path_buf(),
            })
        }
    }

    /// Opens `path` at or strictly beneath `root` via descriptor-anchored `O_NOFOLLOW` descent.
    ///
    /// # Errors
    /// Returns `invalid_path` on containment, symlink, or non-directory violations, or `io` on OS errors.
    pub(crate) fn open(root: &Path, path: &Path) -> Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self {
                fd: open_owned_dir_fd(root, path)?,
            })
        }
        #[cfg(not(unix))]
        {
            verify_owned_directory_inner(root, path)?;
            Ok(Self {
                path: path.to_path_buf(),
            })
        }
    }

    /// Opens a regular file strictly beneath this held directory descriptor using
    /// `O_NOFOLLOW` descent for every interior component and leaf.
    ///
    /// # Errors
    /// Returns `invalid_path` if `parts` is empty or any component is a symlink or wrong file type,
    /// or `io` on OS errors.
    pub(crate) fn open_relative_regular_file(
        &self,
        parts: &[&std::ffi::OsStr],
        display_path: &Path,
    ) -> Result<File> {
        if parts.is_empty() {
            return Err(invalid_path(format!(
                "custody file path must be strictly beneath root: {}",
                display_path.display()
            )));
        }
        #[cfg(unix)]
        {
            use rustix::fs::{FileType, Mode, OFlags, fcntl_getfl, fcntl_setfl, fstat, openat};
            use rustix::io::Errno;

            let mut held_dirs: Vec<rustix::fd::OwnedFd> =
                Vec::with_capacity(parts.len().saturating_sub(1));
            let mut current_display = std::path::PathBuf::new();
            for segment in &parts[..parts.len() - 1] {
                current_display.push(segment);
                let parent = held_dirs.last().unwrap_or(&self.fd);
                let child =
                    open_child_dir_nofollow(parent, segment, &current_display, display_path)?;
                held_dirs.push(child);
            }
            let leaf = parts[parts.len() - 1];
            let parent = held_dirs.last().unwrap_or(&self.fd);
            let fd = openat(
                parent,
                leaf,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|errno| match errno {
                Errno::LOOP | Errno::MLINK => invalid_path(format!(
                    "custody path traverses a symlink at {}: {}",
                    display_path.display(),
                    display_path.display()
                )),
                Errno::ISDIR => invalid_path(format!(
                    "custody path must be a regular file: {}",
                    display_path.display()
                )),
                other => Error::from(std::io::Error::from(other)),
            })?;
            let stat = fstat(&fd).map_err(std::io::Error::from)?;
            if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
                return Err(invalid_path(format!(
                    "custody path must be a regular file: {}",
                    display_path.display()
                )));
            }
            let flags = fcntl_getfl(&fd).map_err(std::io::Error::from)?;
            if flags.contains(OFlags::NONBLOCK) {
                fcntl_setfl(&fd, flags & !OFlags::NONBLOCK).map_err(std::io::Error::from)?;
            }
            Ok(File::from(fd))
        }
        #[cfg(not(unix))]
        {
            let mut full = self.path.clone();
            for segment in parts {
                full.push(segment);
            }
            preflight_components_below(&self.path, display_path, parts, false)?;
            open_regular_file_nofollow_inner(&full)
        }
    }

    /// Creates a brand-new regular file strictly inside this held directory (`O_CREAT | O_EXCL | O_NOFOLLOW`).
    pub(crate) fn create_new_file(&self, name: &str) -> Result<File> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags, openat};
            let fd = openat(
                &self.fd,
                name,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            )
            .map_err(std::io::Error::from)?;
            Ok(File::from(fd))
        }
        #[cfg(not(unix))]
        {
            let file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(self.path.join(name))?;
            Ok(file)
        }
    }

    /// Atomically publishes `existing` at `new_name` strictly inside this held directory (`linkat`).
    pub(crate) fn link_new_entry(&self, existing: &str, new_name: &str) -> Result<()> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, linkat};
            linkat(&self.fd, existing, &self.fd, new_name, AtFlags::empty())
                .map_err(std::io::Error::from)?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            fs::hard_link(self.path.join(existing), self.path.join(new_name))?;
            Ok(())
        }
    }

    /// Returns `true` if direct child `name` exists without following symlinks.
    pub(crate) fn entry_exists_nofollow(&self, name: &str) -> Result<bool> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, statat};
            use rustix::io::Errno;
            match statat(&self.fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(_) => Ok(true),
                Err(Errno::NOENT) => Ok(false),
                Err(errno) => Err(Error::from(std::io::Error::from(errno))),
            }
        }
        #[cfg(not(unix))]
        {
            match fs::symlink_metadata(self.path.join(name)) {
                Ok(_) => Ok(true),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(err) => Err(err.into()),
            }
        }
    }

    /// Enumerates direct regular-file children on this held descriptor, invoking `accept`
    /// incrementally for every entry so validation and byte-allowance enforcement halt before
    /// allocating an unbounded list.
    ///
    /// # Errors
    /// Returns `invalid_path` if any child is a symlink, subdirectory, FIFO, or non-UTF-8 name,
    /// or propagates the first error returned by `accept`.
    pub(crate) fn collect_regular_entries_bounded<F>(&self, mut accept: F) -> Result<Vec<String>>
    where
        F: FnMut(&str) -> Result<()>,
    {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, openat, statat};
            let scan_fd = openat(
                &self.fd,
                ".",
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(std::io::Error::from)?;
            let mut dir = Dir::new(scan_fd).map_err(std::io::Error::from)?;
            let mut names = Vec::new();
            while let Some(entry_result) = dir.read() {
                let entry = entry_result.map_err(std::io::Error::from)?;
                let raw_name = entry.file_name();
                let bytes = raw_name.to_bytes();
                if bytes == b"." || bytes == b".." {
                    continue;
                }
                let stat = statat(&self.fd, raw_name, AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(std::io::Error::from)?;
                if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
                    return Err(invalid_path("custody directory contains non-regular entry"));
                }
                let name = std::str::from_utf8(bytes)
                    .map_err(|_| invalid_path("custody directory entry name is not valid UTF-8"))?;
                accept(name)?;
                names.push(name.to_string());
            }
            Ok(names)
        }
        #[cfg(not(unix))]
        {
            let mut names = Vec::new();
            for entry in fs::read_dir(&self.path)? {
                let entry = entry?;
                let meta = fs::symlink_metadata(entry.path())?;
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(invalid_path("custody directory contains non-regular entry"));
                }
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| invalid_path("custody directory entry name is not valid UTF-8"))?;
                accept(&name)?;
                names.push(name);
            }
            Ok(names)
        }
    }

    /// Unlinks a direct non-directory child relative to this anchored directory descriptor.
    pub(crate) fn unlink_entry(&self, name: &str) -> Result<()> {
        #[cfg(unix)]
        {
            use rustix::fs::{AtFlags, unlinkat};
            unlinkat(&self.fd, name, AtFlags::empty()).map_err(std::io::Error::from)?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            fs::remove_file(self.path.join(name))?;
            Ok(())
        }
    }

    /// Flushes this anchored directory descriptor to durable storage.
    pub(crate) fn sync(&self) -> Result<()> {
        #[cfg(unix)]
        {
            rustix::fs::fsync(&self.fd).map_err(std::io::Error::from)?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            File::open(&self.path)?.sync_all()?;
            Ok(())
        }
    }
}

/// Recursively verifies that every directory and file below `root` is non-symlink and regular.
///
/// `root` itself is opened as a directory without `O_NOFOLLOW` so system-linked roots
/// such as `/tmp` remain valid. Every entry strictly beneath `root` is inspected
/// without following symlinks and subdirectories are descended via `openat(O_DIRECTORY | O_NOFOLLOW)`.
///
/// # Errors
/// Returns `invalid_path` if any descendant is a symlink, FIFO, socket, device, or
/// exceeds [`MAX_CUSTODY_TREE_DEPTH`], or `io` if `root` cannot be opened.
pub fn verify_tree_no_symlinks(root: impl AsRef<Path>) -> Result<TreeCustodyReport> {
    verify_tree_no_symlinks_inner(root.as_ref())
}

fn is_not_found(error: &Error) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .is_some_and(|io_err| io_err.kind() == std::io::ErrorKind::NotFound)
}

fn invalid_path(message: impl Into<String>) -> Error {
    Error::refusal("invalid_path", message)
}

pub(crate) fn read_opened_file_bounded(file: File, limit: usize) -> Result<Vec<u8>> {
    let len = file.metadata()?.len();
    if len > limit as u64 {
        return Err(Error::refusal(
            "metadata_capacity",
            "custody file exceeds its byte allowance",
        ));
    }
    let mut bytes = Vec::with_capacity(usize::try_from(len).unwrap_or(0).min(limit));
    file.take(limit.saturating_add(1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::refusal(
            "metadata_capacity",
            "custody file exceeds its byte allowance",
        ));
    }
    Ok(bytes)
}

/// Extracts normal path components strictly beneath an absolute `root` without filesystem access.
pub(crate) fn relative_normal_components<'a>(
    root: &Path,
    path: &'a Path,
) -> Result<Vec<&'a std::ffi::OsStr>> {
    normal_components_below(root, path, false)
}

fn normal_components_below<'a>(
    root: &Path,
    path: &'a Path,
    allow_equal: bool,
) -> Result<Vec<&'a std::ffi::OsStr>> {
    if !root.is_absolute() {
        return Err(invalid_path("custody root must be an absolute path"));
    }
    if path
        .to_string_lossy()
        .split(['/', '\\'])
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(invalid_path(format!(
            "custody path contains non-canonical segments: {}",
            path.display()
        )));
    }
    let relative = path.strip_prefix(root).map_err(|_| {
        invalid_path(format!(
            "custody path escapes root {}: {}",
            root.display(),
            path.display()
        ))
    })?;
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            Component::Normal(segment) => parts.push(segment),
            _ => {
                return Err(invalid_path(format!(
                    "custody path contains non-normal component: {}",
                    path.display()
                )));
            }
        }
    }
    if parts.is_empty() && !allow_equal {
        return Err(invalid_path(format!(
            "custody file path must be strictly beneath root {}: {}",
            root.display(),
            path.display()
        )));
    }
    Ok(parts)
}

#[cfg(unix)]
fn open_regular_file_nofollow_inner(path: &Path) -> Result<File> {
    use rustix::fs::{FileType, Mode, OFlags, fcntl_getfl, fcntl_setfl, fstat, open};
    use rustix::io::Errno;

    let fd = open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| match errno {
        Errno::LOOP | Errno::MLINK => invalid_path(format!(
            "custody path must not be a symlink: {}",
            path.display()
        )),
        Errno::ISDIR => invalid_path(format!(
            "custody path must be a regular file: {}",
            path.display()
        )),
        other => Error::from(std::io::Error::from(other)),
    })?;
    let stat = fstat(&fd).map_err(std::io::Error::from)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(invalid_path(format!(
            "custody path must be a regular file: {}",
            path.display()
        )));
    }
    let flags = fcntl_getfl(&fd).map_err(std::io::Error::from)?;
    if flags.contains(OFlags::NONBLOCK) {
        fcntl_setfl(&fd, flags & !OFlags::NONBLOCK).map_err(std::io::Error::from)?;
    }
    Ok(File::from(fd))
}

#[cfg(not(unix))]
fn open_regular_file_nofollow_inner(path: &Path) -> Result<File> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(invalid_path(format!(
            "custody path must be a regular non-symlink file: {}",
            path.display()
        )));
    }
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid_path(format!(
            "custody path must be a regular non-symlink file: {}",
            path.display()
        )));
    }
    Ok(file)
}

#[cfg(unix)]
fn open_root_dir(root: &Path) -> Result<rustix::fd::OwnedFd> {
    use rustix::fs::{FileType, Mode, OFlags, fstat, open};
    use rustix::io::Errno;

    let fd = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| match errno {
        Errno::NOTDIR => invalid_path(format!(
            "custody root is not a directory: {}",
            root.display()
        )),
        other => Error::from(std::io::Error::from(other)),
    })?;
    let stat = fstat(&fd).map_err(std::io::Error::from)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
        return Err(invalid_path(format!(
            "custody root is not a directory: {}",
            root.display()
        )));
    }
    Ok(fd)
}

#[cfg(unix)]
fn open_child_dir_nofollow(
    parent: &rustix::fd::OwnedFd,
    segment: &std::ffi::OsStr,
    display_component: &Path,
    full_path: &Path,
) -> Result<rustix::fd::OwnedFd> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, openat, statat};
    use rustix::io::Errno;

    let child = openat(
        parent,
        segment,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| {
        if errno == Errno::LOOP
            || errno == Errno::MLINK
            || (errno == Errno::NOTDIR
                && statat(parent, segment, AtFlags::SYMLINK_NOFOLLOW)
                    .is_ok_and(|st| FileType::from_raw_mode(st.st_mode) == FileType::Symlink))
        {
            return invalid_path(format!(
                "custody path traverses a symlink at {}: {}",
                display_component.display(),
                full_path.display()
            ));
        }
        if errno == Errno::NOTDIR {
            return invalid_path(format!(
                "custody path component is not a directory at {}: {}",
                display_component.display(),
                full_path.display()
            ));
        }
        Error::from(std::io::Error::from(errno))
    })?;
    let stat = fstat(&child).map_err(std::io::Error::from)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
        return Err(invalid_path(format!(
            "custody path component is not a directory at {}: {}",
            display_component.display(),
            full_path.display()
        )));
    }
    Ok(child)
}

#[cfg(not(unix))]
fn preflight_components_below(
    root: &Path,
    path: &Path,
    parts: &[&std::ffi::OsStr],
    leaf_is_dir: bool,
) -> Result<()> {
    let mut current = root.to_owned();
    let last_index = parts.len().saturating_sub(1);
    for (index, segment) in parts.iter().enumerate() {
        current.push(segment);
        let meta = fs::symlink_metadata(&current)?;
        if meta.file_type().is_symlink() {
            return Err(invalid_path(format!(
                "custody path traverses a symlink at {}: {}",
                current.display(),
                path.display()
            )));
        }
        let expect_dir = leaf_is_dir || index < last_index;
        if expect_dir {
            if !meta.is_dir() {
                return Err(invalid_path(format!(
                    "custody path component is not a directory at {}: {}",
                    current.display(),
                    path.display()
                )));
            }
        } else if !meta.is_file() {
            return Err(invalid_path(format!(
                "custody path must be a regular file: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn open_owned_dir_fd(root: &Path, path: &Path) -> Result<rustix::fd::OwnedFd> {
    let parts = normal_components_below(root, path, true)?;
    let mut held_dirs = Vec::with_capacity(parts.len().saturating_add(1));
    held_dirs.push(open_root_dir(root)?);
    let mut current_display = root.to_owned();
    for segment in parts {
        current_display.push(segment);
        let parent = held_dirs.last().expect("root descriptor held");
        let child = open_child_dir_nofollow(parent, segment, &current_display, path)?;
        held_dirs.push(child);
    }
    Ok(held_dirs.pop().expect("at least root descriptor held"))
}

#[cfg(unix)]
fn open_owned_regular_file_inner(root: &Path, path: &Path) -> Result<File> {
    use rustix::fs::{FileType, Mode, OFlags, fcntl_getfl, fcntl_setfl, fstat, openat};
    use rustix::io::Errno;

    let parts = normal_components_below(root, path, false)?;
    let mut held_dirs = Vec::with_capacity(parts.len());
    held_dirs.push(open_root_dir(root)?);
    let mut current_display = root.to_owned();
    for segment in &parts[..parts.len() - 1] {
        current_display.push(segment);
        let parent = held_dirs.last().expect("root descriptor held");
        let child = open_child_dir_nofollow(parent, segment, &current_display, path)?;
        held_dirs.push(child);
    }
    let leaf = parts[parts.len() - 1];
    let parent = held_dirs.last().expect("parent descriptor held");
    let fd = openat(
        parent,
        leaf,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| match errno {
        Errno::LOOP | Errno::MLINK => invalid_path(format!(
            "custody path traverses a symlink at {}: {}",
            path.display(),
            path.display()
        )),
        Errno::ISDIR => invalid_path(format!(
            "custody path must be a regular file: {}",
            path.display()
        )),
        other => Error::from(std::io::Error::from(other)),
    })?;
    let stat = fstat(&fd).map_err(std::io::Error::from)?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(invalid_path(format!(
            "custody path must be a regular file: {}",
            path.display()
        )));
    }
    let flags = fcntl_getfl(&fd).map_err(std::io::Error::from)?;
    if flags.contains(OFlags::NONBLOCK) {
        fcntl_setfl(&fd, flags & !OFlags::NONBLOCK).map_err(std::io::Error::from)?;
    }
    Ok(File::from(fd))
}

#[cfg(not(unix))]
fn open_owned_regular_file_inner(root: &Path, path: &Path) -> Result<File> {
    let parts = normal_components_below(root, path, false)?;
    preflight_components_below(root, path, &parts, false)?;
    open_regular_file_nofollow_inner(path)
}

#[cfg(unix)]
fn verify_owned_directory_inner(root: &Path, path: &Path) -> Result<()> {
    open_owned_dir_fd(root, path).map(|_| ())
}

#[cfg(not(unix))]
fn verify_owned_directory_inner(root: &Path, path: &Path) -> Result<()> {
    let parts = normal_components_below(root, path, true)?;
    let root_meta = fs::metadata(root)?;
    if !root_meta.is_dir() {
        return Err(invalid_path(format!(
            "custody root is not a directory: {}",
            root.display()
        )));
    }
    preflight_components_below(root, path, &parts, true)
}

#[cfg(unix)]
fn verify_tree_no_symlinks_inner(root: &Path) -> Result<TreeCustodyReport> {
    let root_fd = open_root_dir(root)?;
    let mut report = TreeCustodyReport::default();
    walk_tree_anchored(root_fd, root, 0, &mut report)?;
    Ok(report)
}

#[cfg(unix)]
fn walk_tree_anchored(
    dir_fd: rustix::fd::OwnedFd,
    display_dir: &Path,
    depth: usize,
    report: &mut TreeCustodyReport,
) -> Result<()> {
    use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, fstat, openat, statat};
    use rustix::io::Errno;
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    if depth > MAX_CUSTODY_TREE_DEPTH {
        return Err(invalid_path(format!(
            "custody directory tree exceeds maximum depth {MAX_CUSTODY_TREE_DEPTH} at {}",
            display_dir.display()
        )));
    }
    let mut dir = Dir::new(dir_fd).map_err(std::io::Error::from)?;
    while let Some(entry_result) = dir.read() {
        let entry = entry_result.map_err(std::io::Error::from)?;
        let raw_name = entry.file_name();
        let name_bytes = raw_name.to_bytes();
        if name_bytes == b"." || name_bytes == b".." {
            continue;
        }
        let child_display = display_dir.join(OsStr::from_bytes(name_bytes));
        let parent_fd = dir.fd().map_err(std::io::Error::from)?;
        let stat =
            statat(parent_fd, raw_name, AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => {
                report.regular_files_checked += 1;
            }
            FileType::Directory => {
                let child_fd = openat(
                    parent_fd,
                    raw_name,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|errno| match errno {
                    Errno::LOOP | Errno::MLINK | Errno::NOTDIR => invalid_path(format!(
                        "custody tree contains symlink or non-directory at {}",
                        child_display.display()
                    )),
                    other => Error::from(std::io::Error::from(other)),
                })?;
                let child_stat = fstat(&child_fd).map_err(std::io::Error::from)?;
                if FileType::from_raw_mode(child_stat.st_mode) != FileType::Directory {
                    return Err(invalid_path(format!(
                        "custody tree entry changed type at {}",
                        child_display.display()
                    )));
                }
                report.directories_checked += 1;
                walk_tree_anchored(child_fd, &child_display, depth + 1, report)?;
            }
            FileType::Symlink => {
                return Err(invalid_path(format!(
                    "custody tree contains symlink at {}",
                    child_display.display()
                )));
            }
            _ => {
                return Err(invalid_path(format!(
                    "custody tree contains non-regular file at {}",
                    child_display.display()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn verify_tree_no_symlinks_inner(root: &Path) -> Result<TreeCustodyReport> {
    let root_meta = fs::metadata(root)?;
    if !root_meta.is_dir() {
        return Err(invalid_path(format!(
            "custody root is not a directory: {}",
            root.display()
        )));
    }
    let mut report = TreeCustodyReport::default();
    walk_tree_fallback(root, 0, &mut report)?;
    Ok(report)
}

#[cfg(not(unix))]
fn walk_tree_fallback(dir: &Path, depth: usize, report: &mut TreeCustodyReport) -> Result<()> {
    if depth > MAX_CUSTODY_TREE_DEPTH {
        return Err(invalid_path(format!(
            "custody directory tree exceeds maximum depth {MAX_CUSTODY_TREE_DEPTH} at {}",
            dir.display()
        )));
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(invalid_path(format!(
                "custody tree contains symlink at {}",
                path.display()
            )));
        }
        if meta.is_dir() {
            report.directories_checked += 1;
            walk_tree_fallback(&path, depth + 1, report)?;
        } else if meta.is_file() {
            report.regular_files_checked += 1;
        } else {
            return Err(invalid_path(format!(
                "custody tree contains non-regular file at {}",
                path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regular_and_owned_files_succeed_and_respect_byte_limits() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("objects").join("ds");
        fs::create_dir_all(&nested).unwrap();
        let file_path = nested.join("manifest.json");
        fs::write(&file_path, br#"{"ok":true}"#).unwrap();

        let bytes = read_regular_file_nofollow_bounded(&file_path, 64).unwrap();
        assert_eq!(bytes, br#"{"ok":true}"#);

        let owned_bytes = read_owned_regular_file_bounded(dir.path(), &file_path, 64).unwrap();
        assert_eq!(owned_bytes, br#"{"ok":true}"#);

        let over = read_owned_regular_file_bounded(dir.path(), &file_path, 4).unwrap_err();
        assert_eq!(over.code(), "metadata_capacity");

        verify_owned_directory(dir.path(), dir.path()).unwrap();
        verify_owned_directory(dir.path(), &nested).unwrap();

        let report = verify_tree_no_symlinks(dir.path()).unwrap();
        assert_eq!(
            report,
            TreeCustodyReport {
                directories_checked: 2,
                regular_files_checked: 1,
            }
        );
    }

    #[test]
    fn path_escape_traversal_and_directory_leaf_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("secret.json");
        fs::write(&outside_file, b"{}").unwrap();

        assert_eq!(
            open_owned_regular_file(dir.path(), &outside_file)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        let traversal = dir.path().join("sub").join("..").join("secret.json");
        assert_eq!(
            open_owned_regular_file(dir.path(), &traversal)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert_eq!(
            open_regular_file_nofollow(dir.path()).unwrap_err().code(),
            "invalid_path"
        );
        assert_eq!(
            open_owned_regular_file(Path::new("relative/root"), Path::new("relative/root/a"))
                .unwrap_err()
                .code(),
            "invalid_path"
        );
    }

    #[cfg(unix)]
    #[test]
    fn leaf_symlink_interior_symlink_and_fifo_are_refused_while_linked_root_works() {
        use std::os::unix::fs::symlink;

        let holder = tempfile::tempdir().unwrap();
        let real_root = holder.path().join("real-root");
        let real_dir = real_root.join("objects").join("ds");
        fs::create_dir_all(&real_dir).unwrap();
        let real_file = real_dir.join("data.json");
        fs::write(&real_file, b"{\"v\":1}").unwrap();

        // 1. Root boundary itself may be a symlink (like /tmp on macOS).
        let linked_root = holder.path().join("linked-root");
        symlink(&real_root, &linked_root).unwrap();
        let via_linked_root = linked_root.join("objects").join("ds").join("data.json");
        assert_eq!(
            read_owned_regular_file_bounded(&linked_root, &via_linked_root, 64).unwrap(),
            b"{\"v\":1}"
        );
        assert_eq!(
            verify_tree_no_symlinks(&linked_root).unwrap(),
            TreeCustodyReport {
                directories_checked: 2,
                regular_files_checked: 1,
            }
        );

        // 2. Leaf symlink below root is refused both unanchored and anchored.
        let leaf_link = real_dir.join("alias.json");
        symlink(&real_file, &leaf_link).unwrap();
        assert_eq!(
            open_regular_file_nofollow(&leaf_link).unwrap_err().code(),
            "invalid_path"
        );
        assert_eq!(
            open_owned_regular_file(&real_root, &leaf_link)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert_eq!(
            verify_tree_no_symlinks(&real_root).unwrap_err().code(),
            "invalid_path"
        );
        fs::remove_file(&leaf_link).unwrap();

        // 3. Interior directory symlink below root is refused even when final leaf is regular.
        let dir_link = real_root.join("objects").join("ds-alias");
        symlink(&real_dir, &dir_link).unwrap();
        let via_dir_link = dir_link.join("data.json");
        assert_eq!(
            open_owned_regular_file(&real_root, &via_dir_link)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert_eq!(
            verify_owned_directory(&real_root, &dir_link)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert_eq!(
            verify_tree_no_symlinks(&real_root).unwrap_err().code(),
            "invalid_path"
        );
        fs::remove_file(&dir_link).unwrap();

        // 4. Named pipe (FIFO) is refused immediately without blocking.
        let fifo_path = real_dir.join("pipe.fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo_path)
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo failed");
        assert_eq!(
            open_regular_file_nofollow(&fifo_path).unwrap_err().code(),
            "invalid_path"
        );
        assert_eq!(
            open_owned_regular_file(&real_root, &fifo_path)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert_eq!(
            verify_tree_no_symlinks(&real_root).unwrap_err().code(),
            "invalid_path"
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_regular_file_nofollow_clears_nonblock_flag_on_returned_descriptor() {
        use rustix::fs::{OFlags, fcntl_getfl};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plain.txt");
        fs::write(&path, b"hello").unwrap();
        let file = open_regular_file_nofollow(&path).unwrap();
        let flags = fcntl_getfl(&file).unwrap();
        assert!(
            !flags.contains(OFlags::NONBLOCK),
            "O_NONBLOCK must be cleared after fstat verification"
        );
    }

    #[cfg(unix)]
    #[test]
    fn storage_verify_object_refuses_symlinks_via_nofollow() {
        use crate::model::{Id, ObjectRef};

        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("object.bin");
        fs::write(&real, b"immutable-payload").unwrap();
        let link = dir.path().join("alias.bin");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        let digest = blake3::hash(b"immutable-payload").to_hex().to_string();
        let owner = Id::new("comments").unwrap();
        let valid = ObjectRef {
            owner: owner.clone(),
            path: real.to_string_lossy().into_owned(),
            digest: digest.clone(),
            bytes: 17,
        };
        crate::storage::verify_object(&valid).unwrap();

        let symlinked = ObjectRef {
            owner,
            path: link.to_string_lossy().into_owned(),
            digest,
            bytes: 17,
        };
        assert_eq!(
            crate::storage::verify_object(&symlinked)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
    }

    #[cfg(unix)]
    #[test]
    fn anchored_descriptor_hashes_original_file_across_path_replacement_and_owned_dir_unlinks_safely()
     {
        use crate::model::{Id, ObjectRef};

        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("objects");
        fs::create_dir_all(&data_dir).unwrap();
        let path = data_dir.join("part-0.parquet");
        fs::write(&path, b"original-payload").unwrap();

        // Open once via descriptor-anchored O_NOFOLLOW walk, then replace the path with a symlink.
        let held = open_owned_regular_file(dir.path(), &path).unwrap();
        let decoy = dir.path().join("decoy.parquet");
        fs::write(&decoy, b"tampered-payload!!").unwrap();
        fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&decoy, &path).unwrap();

        // Hashing and verifying the held descriptor still reflects the checked original bytes.
        let owner = Id::new("comments").unwrap();
        let expected_digest = blake3::hash(b"original-payload").to_hex().to_string();
        let verified = crate::storage::object_from_file(&owner, &path, held).unwrap();
        assert_eq!(verified.digest, expected_digest);
        assert_eq!(verified.bytes, 16);

        // Fresh path-based open now refuses the replacement symlink, while absent path returns None.
        assert_eq!(
            open_owned_regular_file_if_present(dir.path(), &path)
                .unwrap_err()
                .code(),
            "invalid_path"
        );
        assert!(
            open_owned_regular_file_if_present(dir.path(), dir.path().join("objects/missing.bin"))
                .unwrap()
                .is_none()
        );
        let obj_check = ObjectRef {
            owner,
            path: decoy.to_string_lossy().into_owned(),
            digest: blake3::hash(b"tampered-payload!!").to_hex().to_string(),
            bytes: 18,
        };
        let decoy_fd = open_owned_regular_file(dir.path(), &decoy).unwrap();
        crate::storage::verify_object_file(&obj_check, decoy_fd).unwrap();

        // OwnedDir operates on the anchored directory descriptor even after renaming the path.
        let attempt = dir.path().join("attempt-1");
        fs::create_dir(&attempt).unwrap();
        fs::write(attempt.join("object-0"), b"abc").unwrap();
        let owned_dir = OwnedDir::open(dir.path(), &attempt).unwrap();
        assert!(!owned_dir.entry_exists_nofollow("point.json").unwrap());
        assert_eq!(
            owned_dir
                .collect_regular_entries_bounded(|_| Ok(()))
                .unwrap(),
            vec!["object-0"]
        );

        let renamed = dir.path().join("attempt-moved");
        fs::rename(&attempt, &renamed).unwrap();
        let fake_attempt = dir.path().join("attempt-1");
        fs::create_dir(&fake_attempt).unwrap();
        fs::write(fake_attempt.join("object-0"), b"do-not-delete").unwrap();

        owned_dir.unlink_entry("object-0").unwrap();
        owned_dir.sync().unwrap();
        assert!(!renamed.join("object-0").exists());
        assert!(
            fake_attempt.join("object-0").exists(),
            "descriptor-anchored unlinkat must not touch a replacement directory at the old path"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn native_pin_root_retains_opened_directory_handle_across_root_replacement() {
        use crate::model::Id;
        use crate::storage::Objects;

        let dir = tempfile::tempdir().unwrap();
        let table_root = dir.path().join("table-root");
        let data_dir = table_root.join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let leaf = data_dir.join("part-0.parquet");
        fs::write(&leaf, b"legitimate-table-bytes").unwrap();

        // PinRoot resolves and opens the table root directory descriptor ONCE.
        let objects = Objects::Local;
        let pin_root = objects.pin_root(table_root.to_str().unwrap()).unwrap();

        // Swap the entire table root directory on disk with an attacker directory.
        let moved_root = dir.path().join("table-root-moved");
        fs::rename(&table_root, &moved_root).unwrap();
        let swapped_data = table_root.join("data");
        fs::create_dir_all(&swapped_data).unwrap();
        fs::write(
            swapped_data.join("part-0.parquet"),
            b"attacker-swapped-bytes!!",
        )
        .unwrap();

        // Admission through PinRoot MUST open and hash strictly relative to the originally
        // opened root directory handle, never the swapped replacement root!
        let owner = Id::new("comments").unwrap();
        let handle = tokio::runtime::Handle::current();
        let admitted = pin_root
            .admit_new_object(&owner, leaf.to_str().unwrap(), &objects, &handle)
            .unwrap();
        assert_eq!(
            admitted.digest,
            blake3::hash(b"legitimate-table-bytes").to_hex().to_string()
        );
        assert_eq!(admitted.bytes, 22);
    }
}
