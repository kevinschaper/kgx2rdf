use ahash::AHashMap;

pub struct CurieExpander {
    /// prefix -> namespace URI mapping
    prefix_map: AHashMap<String, String>,
}

impl CurieExpander {
    pub fn new(map: impl IntoIterator<Item = (String, String)>) -> Self {
        Self {
            prefix_map: map.into_iter().collect(),
        }
    }

    /// Expand "MONDO:0000001" to "http://purl.obolibrary.org/obo/MONDO_0000001"
    pub fn expand(&self, curie: &str) -> Option<String> {
        let (prefix, local) = curie.split_once(':')?;
        let namespace = self.prefix_map.get(prefix)?;
        Some(format!("{}{}", namespace, local))
    }

    /// Check if string looks like a CURIE (contains single colon, not URL)
    pub fn is_curie(value: &str) -> bool {
        if value.starts_with("http://") || value.starts_with("https://") {
            return false;
        }
        let colon_count = value.matches(':').count();
        colon_count == 1 && !value.starts_with(':') && !value.ends_with(':')
    }

    /// Expand CURIE or return URI unchanged.
    /// Recognizes http://, https://, and urn: as URI schemes.
    pub fn expand_or_passthrough(&self, value: &str) -> Option<String> {
        if Self::is_curie(value) {
            self.expand(value)
        } else if value.starts_with("http://")
            || value.starts_with("https://")
            || value.starts_with("urn:")
        {
            Some(value.to_string())
        } else {
            None // Invalid - neither CURIE nor URI
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_curie_expansion() {
        let expander = CurieExpander::new([
            ("MONDO".into(), "http://purl.obolibrary.org/obo/MONDO_".into()),
            ("biolink".into(), "https://w3id.org/biolink/vocab/".into()),
        ]);

        assert_eq!(
            expander.expand("MONDO:0000001"),
            Some("http://purl.obolibrary.org/obo/MONDO_0000001".into())
        );
        assert_eq!(
            expander.expand("biolink:Gene"),
            Some("https://w3id.org/biolink/vocab/Gene".into())
        );
        assert_eq!(expander.expand("UNKNOWN:123"), None);
    }

    #[test]
    fn test_is_curie() {
        assert!(CurieExpander::is_curie("MONDO:0000001"));
        assert!(CurieExpander::is_curie("biolink:Gene"));
        assert!(!CurieExpander::is_curie("http://example.org/foo"));
        assert!(!CurieExpander::is_curie("https://example.org/foo"));
        assert!(!CurieExpander::is_curie("no_colon"));
        assert!(!CurieExpander::is_curie(":leading_colon"));
        assert!(!CurieExpander::is_curie("trailing_colon:"));
    }

    #[test]
    fn test_expand_or_passthrough() {
        let expander = CurieExpander::new([
            ("MONDO".into(), "http://purl.obolibrary.org/obo/MONDO_".into()),
        ]);

        // CURIE gets expanded
        assert_eq!(
            expander.expand_or_passthrough("MONDO:0000001"),
            Some("http://purl.obolibrary.org/obo/MONDO_0000001".into())
        );

        // URL passes through
        assert_eq!(
            expander.expand_or_passthrough("http://example.org/foo"),
            Some("http://example.org/foo".into())
        );

        // Invalid returns None
        assert_eq!(expander.expand_or_passthrough("not_valid"), None);

        // Unknown prefix returns None
        assert_eq!(expander.expand_or_passthrough("UNKNOWN:123"), None);
    }

    // -----------------------------------------------------------------------
    // Golden-expectation: urn:uuid: handling
    // -----------------------------------------------------------------------

    /// urn:uuid:xxx has multiple colons, so is_curie returns false.
    /// expand_or_passthrough should recognize it as a URI and pass it through.
    ///
    /// BUG: Currently urn:uuid:xxx is not recognized as http/https URI,
    /// so expand_or_passthrough returns None, causing edge code to double-wrap.
    #[test]
    fn test_urn_uuid_passthrough() {
        let expander = CurieExpander::new([
            ("uuid".into(), "urn:uuid:".into()),
        ]);

        // urn:uuid:xxx should pass through unchanged
        assert_eq!(
            expander.expand_or_passthrough("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c"),
            Some("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c".into()),
            "urn:uuid: URIs should pass through unchanged"
        );
    }

    /// uuid:xxx is a valid CURIE that should expand via the prefix map
    #[test]
    fn test_uuid_curie_expansion() {
        let expander = CurieExpander::new([
            ("uuid".into(), "urn:uuid:".into()),
        ]);

        assert_eq!(
            expander.expand_or_passthrough("uuid:d96679d2-175f-11f1-a958-edb5bb5dd199"),
            Some("urn:uuid:d96679d2-175f-11f1-a958-edb5bb5dd199".into()),
            "uuid: CURIE should expand to urn:uuid:"
        );
    }

    /// Bare UUIDs (no prefix) are neither CURIEs nor http URIs.
    /// Currently returns None; golden file maps these to UNKNOWN namespace.
    #[test]
    fn test_bare_uuid_returns_none() {
        let expander = CurieExpander::new([]);

        // Bare UUID is not a CURIE and not a URI
        assert_eq!(
            expander.expand_or_passthrough("e8a2e768-0042-11f0-8d45-6045bd4c917b"),
            None,
            "Bare UUID should return None (no valid expansion)"
        );
    }
}
