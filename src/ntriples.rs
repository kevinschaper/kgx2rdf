use std::io::Write;

pub const XSD_STRING: &str = "http://www.w3.org/2001/XMLSchema#string";
pub const XSD_BOOLEAN: &str = "http://www.w3.org/2001/XMLSchema#boolean";
pub const XSD_INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";
pub const XSD_DOUBLE: &str = "http://www.w3.org/2001/XMLSchema#double";

/// Escape a string for N-Triples literal syntax.
fn escape_ntriples(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => result.push_str("\\\\"),
            '"' => result.push_str("\\\""),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            _ => result.push(ch),
        }
    }
    result
}

/// Write a triple where the object is a URI: `<s> <p> <o> .`
#[inline]
pub fn write_uri_triple(w: &mut impl Write, s: &str, p: &str, o: &str) -> std::io::Result<()> {
    writeln!(w, "<{s}> <{p}> <{o}> .")
}

/// Write a triple with a typed literal object: `<s> <p> "value"^^<datatype> .`
#[inline]
pub fn write_typed_literal_triple(
    w: &mut impl Write,
    s: &str,
    p: &str,
    value: &str,
    datatype: &str,
) -> std::io::Result<()> {
    let escaped = escape_ntriples(value);
    writeln!(w, "<{s}> <{p}> \"{escaped}\"^^<{datatype}> .")
}

/// Write a triple with a plain literal object (no type): `<s> <p> "value" .`
#[inline]
pub fn write_plain_literal_triple(
    w: &mut impl Write,
    s: &str,
    p: &str,
    value: &str,
) -> std::io::Result<()> {
    let escaped = escape_ntriples(value);
    writeln!(w, "<{s}> <{p}> \"{escaped}\" .")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_uri_triple() {
        let mut buf = Vec::new();
        write_uri_triple(&mut buf, "http://a", "http://b", "http://c").unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> <http://c> .\n"
        );
    }

    #[test]
    fn test_typed_literal_xsd_string() {
        let mut buf = Vec::new();
        write_typed_literal_triple(&mut buf, "http://a", "http://b", "hello", XSD_STRING).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> \"hello\"^^<http://www.w3.org/2001/XMLSchema#string> .\n"
        );
    }

    #[test]
    fn test_plain_literal() {
        let mut buf = Vec::new();
        write_plain_literal_triple(&mut buf, "http://a", "http://b", "hello").unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> \"hello\" .\n"
        );
    }

    #[test]
    fn test_escape_special_chars() {
        let mut buf = Vec::new();
        write_typed_literal_triple(&mut buf, "http://a", "http://b", "line1\nline2\ttab \"quoted\" back\\slash", XSD_STRING).unwrap();
        let output = String::from_utf8(buf).unwrap();
        assert!(output.contains("line1\\nline2\\ttab \\\"quoted\\\" back\\\\slash"));
    }

    #[test]
    fn test_typed_boolean() {
        let mut buf = Vec::new();
        write_typed_literal_triple(&mut buf, "http://a", "http://b", "true", XSD_BOOLEAN).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> \"true\"^^<http://www.w3.org/2001/XMLSchema#boolean> .\n"
        );
    }

    #[test]
    fn test_typed_integer() {
        let mut buf = Vec::new();
        write_typed_literal_triple(&mut buf, "http://a", "http://b", "42", XSD_INTEGER).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> \"42\"^^<http://www.w3.org/2001/XMLSchema#integer> .\n"
        );
    }

    #[test]
    fn test_typed_double() {
        let mut buf = Vec::new();
        write_typed_literal_triple(&mut buf, "http://a", "http://b", "3.14", XSD_DOUBLE).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "<http://a> <http://b> \"3.14\"^^<http://www.w3.org/2001/XMLSchema#double> .\n"
        );
    }
}
