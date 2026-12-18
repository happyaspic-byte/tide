//! Secret masking for logs, console output and event streams.
//!
//! Invite links carry the folder key and are treated like passwords. Any
//! place that logs or persists a link/token/key must go through these helpers.
//! Full invite links are returned exactly once, in the response to the request
//! that created them.

/// Mask an invite link so logs/events never contain the folder key.
pub fn mask_invite_link(link: &str) -> String {
    let link = link.trim();
    if link.is_empty() {
        return "<empty>".to_string();
    }
    format!("tide://invite/<masked:{} chars>", link.len())
}

/// Mask any secret (folder key, invite token, bearer token): reveal length only.
pub fn mask_secret(secret: &str) -> String {
    format!("<masked:{} chars>", secret.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn link_masking_hides_payload() {
        let link = "tide://invite/eyJ2IjoxLCJmb2xkZXJfa2V5IjoiU0VDUkVUS0VZU0VDUkVUS0VZIn0";
        let masked = mask_invite_link(link);
        assert!(masked.starts_with("tide://invite/<masked:"));
        assert!(!masked.contains("eyJ2"));
        assert!(!masked.contains("U0VDUkVU"));
        assert!(!masked.contains("tide://invite/eyJ"));
    }

    #[test]
    fn secret_masking_reveals_nothing() {
        let key = "c2VjcmV0LWZvbGRlci1rZXktMzItYnl0ZXM";
        let masked = mask_secret(key);
        assert_eq!(masked, format!("<masked:{} chars>", key.len()));
        assert!(!masked.contains("c2Vj"));
    }

    #[test]
    fn empty_values() {
        assert_eq!(mask_invite_link(""), "<empty>");
        assert_eq!(mask_secret(""), "<masked:0 chars>");
    }
}
