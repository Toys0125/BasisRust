use std::net::IpAddr;

/// Match alternate UUID spellings without case folding opaque identifiers such
/// as did:key values. Empty identities cannot establish ownership or self access.
pub fn same_identity(left: &str, right: &str) -> bool {
    if left.is_empty() || right.is_empty() {
        return false;
    }
    left == right
        || uuid::Uuid::parse_str(left)
            .is_ok_and(|id| uuid::Uuid::parse_str(right).is_ok_and(|other| id == other))
}

/// Canonicalizes UUID identities while leaving non-UUID Basis identities untouched.
pub fn normalize_identity(identity: &str) -> String {
    uuid::Uuid::parse_str(identity)
        .map(|uuid| uuid.hyphenated().to_string())
        .unwrap_or_else(|_| identity.to_owned())
}

/// Canonicalizes textual IP identities, including IPv4-mapped IPv6 addresses.
pub fn normalize_ip(ip: &str) -> String {
    match ip.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => ip.to_string(),
        Ok(IpAddr::V6(ip)) => ip
            .to_ipv4_mapped()
            .map(|mapped| mapped.to_string())
            .unwrap_or_else(|| ip.to_string()),
        Err(_) => ip.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_comparison_only_canonicalizes_uuids() {
        let canonical = "550e8400-e29b-41d4-a716-446655440000";
        let compact = "550E8400E29B41D4A716446655440000";
        assert!(same_identity(canonical, compact));
        assert!(same_identity(compact, canonical));
        assert!(!same_identity(
            canonical,
            "550E8400E29B41D4A716446655440001"
        ));
        assert!(!same_identity(canonical, &format!(" {canonical} ")));
        assert!(same_identity("did:key:zABC", "did:key:zABC"));
        assert!(!same_identity("did:key:zABC", "did:key:zAbc"));
        assert!(!same_identity("", ""));
    }
}
