//! Bytes as hex text.

/// `None` for anything that is not an even-length run of hex digits.
pub fn decode(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

/// In upper case, which is how the protocol writes identifiers.
pub fn encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{:02X}", byte)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_is_read_in_either_case_and_written_in_upper() {
        assert_eq!(decode("00fFa1"), Some(vec![0x00, 0xFF, 0xA1]));
        assert_eq!(encode(&[0x00, 0xFF, 0xA1]), "00FFA1");
        assert_eq!(decode(""), Some(vec![]));
    }

    #[test]
    fn what_is_not_hex_is_refused() {
        for text in ["abc", "zz", "+1", "é", "0x01"] {
            assert_eq!(decode(text), None, "{text}");
        }
    }
}
