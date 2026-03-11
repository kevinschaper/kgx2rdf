use crate::config::PropertyType;
use crate::error::Error;
use linkml_schemaview::identifier::Identifier;
use linkml_schemaview::io::from_yaml;
use linkml_schemaview::schemaview::SchemaView;
use std::collections::HashMap;
use std::path::Path;

/// Pre-resolved column → (predicate_uri, PropertyType) map for parallel processing.
pub type PredicateMap = HashMap<String, (String, PropertyType)>;

const DEFAULT_NAMESPACE: &str = "https://www.example.org/UNKNOWN/";

pub struct BiolinkSchema {
    sv: SchemaView,
    default_prefix_expanded: String,
    cache: HashMap<String, Option<(String, PropertyType)>>,
}

impl BiolinkSchema {
    pub fn from_yaml(path: &Path) -> Result<Self, Error> {
        // Try loading directly first. If it fails due to type mismatches
        // (biolink model uses booleans/numbers/lists where linkml_meta expects strings),
        // preprocess the YAML via serde_yml::Value fixup and retry.
        let schema_def = match from_yaml(path) {
            Ok(s) => s,
            Err(_) => Self::load_fixed_yaml(path)?,
        };

        let mut sv = SchemaView::new();
        sv.add_schema(schema_def)
            .map_err(|e| Error::Schema(e.to_string()))?;

        linkml_schemaview::resolve::resolve_schemas(&mut sv)
            .map_err(|e| Error::Schema(e.to_string()))?;

        let primary = sv
            .primary_schema()
            .ok_or_else(|| Error::Schema("No primary schema found".into()))?;
        let default_prefix_expanded = sv
            .get_default_prefix_for_schema(&primary.id, true)
            .unwrap_or_default();

        Ok(Self {
            sv,
            default_prefix_expanded,
            cache: HashMap::new(),
        })
    }

    /// Fix YAML type mismatches by parsing as serde_yml::Value, then normalizing.
    fn load_fixed_yaml(path: &Path) -> Result<linkml_meta::SchemaDefinition, Error> {
        let raw = std::fs::read_to_string(path)?;
        // Rename `dct:` prefix to `dcterms:` to avoid conflict with linkml_schemaview's
        // built-in dcterms fallback prefix (both map to http://purl.org/dc/terms/).
        let raw = raw
            .replace("dct: 'http://purl.org/dc/terms/'", "dcterms: 'http://purl.org/dc/terms/'")
            .replace("dct:", "dcterms:");
        let reader = std::io::Cursor::new(raw.as_bytes());
        let mut value: serde_yml::Value = {
            let deser = serde_yml::Deserializer::from_reader(reader);
            serde_path_to_error::deserialize(deser)
                .map_err(|e| Error::Schema(format!("YAML parse error: {e}")))?
        };

        Self::normalize_value(&mut value, false);
        Self::deduplicate_prefixes(&mut value);

        let schema_def: linkml_meta::SchemaDefinition = serde_yml::from_value(value)
            .map_err(|e| Error::Schema(format!("Schema deserialization error: {e}")))?;
        Ok(schema_def)
    }

    /// Recursively normalize a serde_yml::Value tree.
    ///
    /// `in_definition` tracks whether we're inside a definition body (where keys
    /// are field names like `deprecated`, `range`, etc.) vs a name-indexed mapping
    /// (where keys are entity names like slot/class/enum names).
    fn normalize_value(val: &mut serde_yml::Value, in_definition: bool) {
        match val {
            serde_yml::Value::Mapping(map) => {
                // Ensure all keys are strings (e.g. permissible_values with int keys)
                let entries: Vec<_> = map
                    .iter()
                    .map(|(k, v)| (Self::value_to_string_key(k), v.clone()))
                    .collect();
                *map = serde_yml::Mapping::new();
                for (k, v) in entries {
                    map.insert(serde_yml::Value::String(k), v);
                }

                // Determine if this mapping's children are definitions.
                // "Name-indexed" mappings have keys like "slots", "classes", "enums",
                // "permissible_values", "prefixes", "types" — their VALUES are definitions.
                // Field-level fixups should only happen inside definitions.
                let is_name_indexed = Self::is_name_indexed_mapping(map);

                if in_definition && !is_name_indexed {
                    // We're in a definition body — keys are field names, apply coercions
                    for key_str in Self::COERCE_TO_STRING_FIELDS {
                        let key = serde_yml::Value::String(key_str.to_string());
                        if let Some(v) = map.get_mut(&key) {
                            Self::coerce_to_string(v);
                        }
                    }
                    for key_str in Self::COERCE_TO_LIST_FIELDS {
                        let key = serde_yml::Value::String(key_str.to_string());
                        if let Some(v) = map.get_mut(&key) {
                            Self::coerce_to_sequence(v);
                        }
                    }
                }

                // Recurse into values
                for (k, v) in map.iter_mut() {
                    let child_in_def = if is_name_indexed {
                        // Children of name-indexed mappings are definitions
                        true
                    } else if in_definition {
                        // Within a definition, sub-mappings are also definitions
                        // (e.g., annotations, slot_usage)
                        matches!(v, serde_yml::Value::Mapping(_))
                    } else {
                        // Top-level: check if the key is a section that contains definitions
                        let k_str = match k {
                            serde_yml::Value::String(s) => s.as_str(),
                            _ => "",
                        };
                        matches!(
                            k_str,
                            "slots" | "classes" | "enums" | "types" | "subsets"
                                | "settings" | "imports" | "prefixes"
                        )
                    };
                    Self::normalize_value(v, child_in_def);
                }
            }
            serde_yml::Value::Sequence(seq) => {
                for item in seq.iter_mut() {
                    // Items in a sequence that are mappings are definitions
                    // (e.g., examples list items, structured_aliases items)
                    let child_in_def = matches!(item, serde_yml::Value::Mapping(_));
                    Self::normalize_value(item, child_in_def);
                }
            }
            _ => {}
        }
    }

    /// Check if a mapping looks like a name-indexed dictionary (names → definitions)
    /// rather than a single definition (field names → values).
    fn is_name_indexed_mapping(map: &serde_yml::Mapping) -> bool {
        // A name-indexed mapping typically has values that are mappings or null.
        // A definition mapping has diverse value types (strings, booleans, lists, etc.)
        // Heuristic: if most values are mappings, it's name-indexed.
        if map.len() < 2 {
            return false;
        }
        let mapping_count = map
            .values()
            .filter(|v| matches!(v, serde_yml::Value::Mapping(_) | serde_yml::Value::Null))
            .count();
        // If >80% of values are mappings/null, treat as name-indexed
        mapping_count * 5 > map.len() * 4
    }

    /// Fields where biolink YAML uses bool/number/list but metamodel expects string
    const COERCE_TO_STRING_FIELDS: &[&str] = &["deprecated", "value"];

    /// Fields where biolink YAML uses a scalar but metamodel expects a list
    const COERCE_TO_LIST_FIELDS: &[&str] = &[
        "in_subset",
        "mixins",
        "apply_to",
        "values_from",
        "id_prefixes",
        "examples",
        "todos",
        "notes",
        "comments",
        "see_also",
        "aliases",
        "exact_mappings",
        "close_mappings",
        "related_mappings",
        "narrow_mappings",
        "broad_mappings",
        "categories",
        "keywords",
    ];

    fn value_to_string_key(val: &serde_yml::Value) -> String {
        match val {
            serde_yml::Value::String(s) => s.clone(),
            serde_yml::Value::Number(n) => n.to_string(),
            serde_yml::Value::Bool(b) => b.to_string(),
            serde_yml::Value::Null => String::new(),
            _ => format!("{val:?}"),
        }
    }

    fn coerce_to_string(val: &mut serde_yml::Value) {
        match val {
            serde_yml::Value::String(_) => {}
            serde_yml::Value::Bool(b) => {
                *val = serde_yml::Value::String(b.to_string());
            }
            serde_yml::Value::Number(n) => {
                *val = serde_yml::Value::String(n.to_string());
            }
            serde_yml::Value::Sequence(seq) => {
                let items: Vec<String> = seq
                    .iter()
                    .map(|v| match v {
                        serde_yml::Value::String(s) => s.clone(),
                        serde_yml::Value::Number(n) => n.to_string(),
                        serde_yml::Value::Bool(b) => b.to_string(),
                        _ => String::new(),
                    })
                    .collect();
                *val = serde_yml::Value::String(format!("[{}]", items.join(", ")));
            }
            serde_yml::Value::Mapping(_) | serde_yml::Value::Null => {
                *val = serde_yml::Value::String(String::new());
            }
            _ => {}
        }
    }

    fn coerce_to_sequence(val: &mut serde_yml::Value) {
        match val {
            serde_yml::Value::Sequence(_) => {} // already a list
            serde_yml::Value::Null => {
                // null → empty list (not [null])
                *val = serde_yml::Value::Sequence(vec![]);
            }
            _ => {
                let item = std::mem::replace(val, serde_yml::Value::Null);
                *val = serde_yml::Value::Sequence(vec![item]);
            }
        }
    }

    /// Remove prefix entries that would duplicate linkml_schemaview's built-in
    /// fallback prefixes. After text-level `dct:` → `dcterms:` renaming, we may
    /// still have the `dcterms` prefix declared in the schema that conflicts.
    fn deduplicate_prefixes(_val: &mut serde_yml::Value) {
        // No-op for now: text-level renaming handles the dct→dcterms case,
        // and the built-in add_missing_prefix checks by prefix name.
    }

    /// Pre-resolve a set of column names into an immutable `PredicateMap`.
    ///
    /// Calls `get_predicate()` for each column and collects the results.
    /// The returned map is `Send + Sync`, suitable for parallel processing.
    pub fn resolve_columns(&mut self, columns: &[String]) -> PredicateMap {
        let mut map = PredicateMap::new();
        for col in columns {
            if let Some((uri, ptype)) = self.get_predicate(col) {
                map.insert(col.clone(), (uri.to_string(), ptype));
            }
        }
        map
    }

    /// Look up a DuckDB column name and return (predicate_uri, PropertyType).
    pub fn get_predicate(&mut self, column: &str) -> Option<(&str, PropertyType)> {
        if !self.cache.contains_key(column) {
            let result = self.resolve_column(column);
            self.cache.insert(column.to_string(), result);
        }
        self.cache
            .get(column)
            .and_then(|opt| opt.as_ref())
            .map(|(uri, pt)| (uri.as_str(), *pt))
    }

    fn resolve_column(&self, column: &str) -> Option<(String, PropertyType)> {
        let conv = self.sv.converter();
        let id = Identifier::new(column);

        match self.sv.get_slot(&id, &conv) {
            Ok(Some(slot)) => {
                let def = slot.definition();

                let predicate_uri = if let Some(ref slot_uri) = def.slot_uri {
                    let uri_id = Identifier::new(slot_uri);
                    match uri_id.to_uri(&conv) {
                        Ok(u) => u.0,
                        Err(_) => format!("{}{}", self.default_prefix_expanded, column),
                    }
                } else {
                    format!("{}{}", self.default_prefix_expanded, column)
                };

                let multivalued = def.multivalued.unwrap_or(false);
                let prop_type = self.resolve_property_type(&slot, &conv, multivalued);

                Some((predicate_uri, prop_type))
            }
            Ok(None) => Some((
                format!("{}{}", DEFAULT_NAMESPACE, column),
                PropertyType::Literal,
            )),
            Err(_) => Some((
                format!("{}{}", DEFAULT_NAMESPACE, column),
                PropertyType::Literal,
            )),
        }
    }

    fn resolve_property_type(
        &self,
        slot: &linkml_schemaview::schemaview::SlotView,
        conv: &curies::Converter,
        multivalued: bool,
    ) -> PropertyType {
        if slot.get_range_enum().is_some() {
            return if multivalued {
                PropertyType::LiteralArray
            } else {
                PropertyType::PlainLiteral
            };
        }

        if slot.is_range_scalar() {
            let range_name = slot.definition().range.as_deref().unwrap_or("string");
            let base_type = self.find_base_type(range_name, conv);
            let scalar_type = match base_type.as_str() {
                "boolean" => PropertyType::BoolLiteral,
                "integer" => PropertyType::IntLiteral,
                "float" | "double" => PropertyType::DoubleLiteral,
                "uri" | "uriorcurie" => PropertyType::Uri,
                _ => PropertyType::Literal,
            };

            if multivalued {
                match scalar_type {
                    PropertyType::Uri => PropertyType::UriArray,
                    _ => PropertyType::LiteralArray,
                }
            } else {
                scalar_type
            }
        } else if slot.get_range_class().is_some() {
            if multivalued {
                PropertyType::UriArray
            } else {
                PropertyType::Uri
            }
        } else if multivalued {
            PropertyType::LiteralArray
        } else {
            PropertyType::Literal
        }
    }

    fn find_base_type(&self, type_name: &str, conv: &curies::Converter) -> String {
        let id = Identifier::new(type_name);
        match self.sv.type_ancestors(&id, conv) {
            Ok(ancestors) => {
                for ancestor in &ancestors {
                    let name = ancestor.to_string();
                    match name.as_str() {
                        "string" | "boolean" | "integer" | "float" | "double" | "uri"
                        | "uriorcurie" => return name,
                        _ => {}
                    }
                }
                "string".to_string()
            }
            Err(_) => "string".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util;

    #[test]
    fn test_schema_loads() {
        let path = test_util::ensure_biolink_model();
        let schema = BiolinkSchema::from_yaml(&path);
        assert!(schema.is_ok(), "Failed to load schema: {:?}", schema.err());
    }

    #[test]
    fn test_category_resolves_to_uri() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("category");
        assert!(result.is_some(), "category should resolve");
        let (uri, ptype) = result.unwrap();
        assert_eq!(uri, "https://w3id.org/biolink/vocab/category");
        assert_eq!(ptype, PropertyType::UriArray);
    }

    #[test]
    fn test_name_resolves_to_literal() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("name");
        assert!(result.is_some(), "name should resolve");
        let (uri, ptype) = result.unwrap();
        assert_eq!(uri, "http://www.w3.org/2000/01/rdf-schema#label");
        assert_eq!(ptype, PropertyType::Literal);
    }

    #[test]
    fn test_unknown_column_falls_back() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("file_source");
        assert!(result.is_some(), "unknown column should fall back to UNKNOWN/");
        let (uri, ptype) = result.unwrap();
        assert_eq!(uri, "https://www.example.org/UNKNOWN/file_source");
        assert_eq!(ptype, PropertyType::Literal);
    }

    // -----------------------------------------------------------------------
    // Property type resolution tests (equivalent to kgx test_get_property_type
    // and test_prepare_object)
    // -----------------------------------------------------------------------

    #[test]
    fn test_id_resolves() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("id");
        assert!(result.is_some(), "id should resolve");
        // id has range 'string' in LinkML (identifier slot), resolves as Literal
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::Literal, "id should be Literal type");
    }

    #[test]
    fn test_predicate_resolves_to_uri() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("predicate");
        assert!(result.is_some(), "predicate should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::Uri, "predicate should be Uri type");
    }

    #[test]
    fn test_subject_resolves_to_uri() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("subject");
        assert!(result.is_some(), "subject should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::Uri, "subject should be Uri type");
    }

    #[test]
    fn test_object_resolves_to_uri() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("object");
        assert!(result.is_some(), "object should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::Uri, "object should be Uri type");
    }

    #[test]
    fn test_description_resolves_to_literal() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("description");
        assert!(result.is_some(), "description should resolve");
        let (uri, ptype) = result.unwrap();
        assert_eq!(uri, "http://purl.org/dc/terms/description");
        assert_eq!(ptype, PropertyType::Literal);
    }

    #[test]
    fn test_negated_resolves_to_bool() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("negated");
        assert!(result.is_some(), "negated should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::BoolLiteral, "negated should be BoolLiteral");
    }

    #[test]
    fn test_has_count_resolves_to_int() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("has_count");
        assert!(result.is_some(), "has_count should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::IntLiteral, "has_count should be IntLiteral");
    }

    #[test]
    fn test_has_percentage_resolves_to_double() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("has_percentage");
        assert!(result.is_some(), "has_percentage should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::DoubleLiteral, "has_percentage should be DoubleLiteral");
    }

    #[test]
    fn test_agent_type_resolves_to_plain_literal() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("agent_type");
        assert!(result.is_some(), "agent_type should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::PlainLiteral, "agent_type (enum range) should be PlainLiteral");
    }

    #[test]
    fn test_knowledge_level_resolves_to_plain_literal() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("knowledge_level");
        assert!(result.is_some(), "knowledge_level should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::PlainLiteral, "knowledge_level (enum range) should be PlainLiteral");
    }

    #[test]
    fn test_provided_by_resolves_to_literal() {
        let mut schema = test_util::get_test_schema();
        let result = schema.get_predicate("provided_by");
        assert!(result.is_some(), "provided_by should resolve");
        let (_, ptype) = result.unwrap();
        assert_eq!(ptype, PropertyType::LiteralArray, "provided_by should be LiteralArray (multivalued string)");
    }

    // -----------------------------------------------------------------------
    // Caching behavior
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // PredicateMap / resolve_columns tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_resolve_columns_matches_get_predicate() {
        let mut schema = test_util::get_test_schema();
        let columns: Vec<String> = vec![
            "name", "category", "description", "subject", "predicate", "object",
            "negated", "has_count", "file_source",
        ]
        .into_iter()
        .map(String::from)
        .collect();

        let pred_map = schema.resolve_columns(&columns);

        // Now verify each entry matches get_predicate
        for col in &columns {
            let from_map = pred_map.get(col).map(|(u, p)| (u.as_str(), *p));
            let from_get = schema.get_predicate(col);
            assert_eq!(from_map, from_get, "Mismatch for column '{col}'");
        }
    }

    #[test]
    fn test_resolve_columns_returns_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<super::PredicateMap>();
    }

    #[test]
    fn test_predicate_caching() {
        let mut schema = test_util::get_test_schema();
        let first = schema.get_predicate("name").map(|(u, p)| (u.to_string(), p));
        let second = schema.get_predicate("name").map(|(u, p)| (u.to_string(), p));
        assert_eq!(first, second, "Cached lookup should return same result");
    }
}
