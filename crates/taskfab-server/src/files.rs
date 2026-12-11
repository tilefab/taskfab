//! Files that hold secrets: refused when readable by group or others (Unix).

use std::path::Path;

use crate::error::ServerError;

/// The text of `path`, a file that holds secrets or rights. On Unix, a file readable by
/// group or others is refused (TRANSPORT §6.1); on Windows there is no check in v1.
pub(crate) fn read_private(path: &Path) -> Result<String, ServerError> {
    let item = path.display().to_string();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .map_err(|e| ServerError::io(&item, &e))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            return Err(ServerError::config(
                &item,
                format!(
                    "the file is readable or writable by group or others (mode {:o}): set it to 0600",
                    mode & 0o777
                ),
            ));
        }
    }
    std::fs::read_to_string(path).map_err(|e| ServerError::io(&item, &e))
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn a_file_readable_by_others_is_refused() {
        let path = std::env::temp_dir().join(format!("taskfab-private-{}", std::process::id()));
        std::fs::write(&path, "x").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_private(&path).is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(read_private(&path).unwrap(), "x");
        std::fs::remove_file(&path).unwrap();
    }
}
