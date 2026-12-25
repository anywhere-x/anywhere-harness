//! Rendering an absolute Device path for a resource reference.
//! The caller owns the Device binding. Rendering does not grant file access.

use std::fmt::Write;

pub fn device_file_uri(device: &str, path: &str) -> Option<String> {
    if device.is_empty() || !device.bytes().all(unreserved) || path.contains('\0') {
        return None;
    }
    let path = if drive_path(path) || path.starts_with("\\\\") {
        path.replace('\\', "/")
    } else {
        path.to_owned()
    };
    if !path.starts_with('/') && !drive_path(&path) {
        return None;
    }
    let mut uri = format!("file://{device}");
    if !path.starts_with('/') {
        uri.push('/');
    }
    for (index, byte) in path.bytes().enumerate() {
        if unreserved(byte) || byte == b'/' || (index == 1 && byte == b':' && drive_path(&path)) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").expect("write to String");
        }
    }
    (uri.len() <= 4_096).then_some(uri)
}

fn unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~')
}

fn drive_path(path: &str) -> bool {
    matches!(path.as_bytes(), [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_locations_preserve_device_case_and_path_bytes() {
        for (path, uri) in [
            ("/a b/文件+#", "file://Dev/a%20b/%E6%96%87%E4%BB%B6%2B%23"),
            ("C:\\a b", "file://Dev/C:/a%20b"),
            ("\\\\nas\\share\\a", "file://Dev//nas/share/a"),
            ("/tmp/a\\b", "file://Dev/tmp/a%5Cb"),
        ] {
            assert_eq!(device_file_uri("Dev", path).as_deref(), Some(uri));
        }
        assert_eq!(device_file_uri("Dev", "relative"), None);
    }
}
