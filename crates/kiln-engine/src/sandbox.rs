//! Keeps file paths inside allowed directories when pipelines come from other people.

use std::path::{Component, Path, PathBuf};

/// Resolves `.` and `..` without touching the file system.
fn lexical(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            c => out.push(c),
        }
    }
    out
}

/// The real location of a path that may not exist yet: its deepest existing ancestor is
/// canonicalized (following symbolic links), the rest appended.
fn real(p: &Path) -> PathBuf {
    let p = lexical(p);
    let mut existing = p.as_path();
    let mut rest = Vec::new();
    loop {
        if let Ok(c) = existing.canonicalize() {
            return rest.iter().rev().fold(c, |acc: PathBuf, n| acc.join(n));
        }
        match (existing.parent(), existing.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                existing = parent;
            }
            _ => return p,
        }
    }
}

/// Whether `path` lies inside one of `roots`, after resolving `..` and symbolic links.
pub(crate) fn within(path: &Path, roots: &[PathBuf]) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let p = real(path);
    roots.iter().any(|r| p.starts_with(real(r)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_escapes() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("data");
        std::fs::create_dir_all(root.join("in")).unwrap();
        let roots = [root.clone()];
        assert!(within(&root.join("in/a.csv"), &roots));
        assert!(within(&root.join("new/dir/out.parquet"), &roots));
        assert!(!within(&root.join("../secret"), &roots));
        assert!(!within(&root.join("in/../../secret"), &roots));
        assert!(!within(Path::new("/etc/passwd"), &roots));
        assert!(!within(Path::new("relative"), &roots));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("/etc", root.join("link")).unwrap();
            assert!(!within(&root.join("link/passwd"), &roots));
        }
    }
}
