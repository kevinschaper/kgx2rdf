use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Deserialize)]
pub struct PropertyConfig {
    pub properties: Properties,
    pub edge_properties: Option<EdgeProperties>,
}

#[derive(Debug, Deserialize)]
pub struct Properties {
    #[serde(default)]
    pub uri: HashMap<String, String>,
    #[serde(default)]
    pub uri_array: HashMap<String, String>,
    #[serde(default)]
    pub literal: HashMap<String, String>,
    #[serde(default)]
    pub literal_array: HashMap<String, String>,
    #[serde(default)]
    pub plain_literal: HashMap<String, String>,
    #[serde(default)]
    pub bool_literal: HashMap<String, String>,
    #[serde(default)]
    pub int_literal: HashMap<String, String>,
    #[serde(default)]
    pub double_literal: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct EdgeProperties {
    #[serde(default)]
    pub uri: HashMap<String, String>,
    #[serde(default)]
    pub uri_array: HashMap<String, String>,
    #[serde(default)]
    pub literal: HashMap<String, String>,
    #[serde(default)]
    pub literal_array: HashMap<String, String>,
    #[serde(default)]
    pub plain_literal: HashMap<String, String>,
    #[serde(default)]
    pub bool_literal: HashMap<String, String>,
    #[serde(default)]
    pub int_literal: HashMap<String, String>,
    #[serde(default)]
    pub double_literal: HashMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropertyType {
    Uri,
    UriArray,
    Literal,
    LiteralArray,
    PlainLiteral,
    BoolLiteral,
    IntLiteral,
    DoubleLiteral,
}

impl PropertyConfig {
    pub fn get_predicate(&self, column: &str) -> Option<(&str, PropertyType)> {
        if let Some(pred) = self.properties.uri.get(column) {
            return Some((pred.as_str(), PropertyType::Uri));
        }
        if let Some(pred) = self.properties.uri_array.get(column) {
            return Some((pred.as_str(), PropertyType::UriArray));
        }
        if let Some(pred) = self.properties.literal.get(column) {
            return Some((pred.as_str(), PropertyType::Literal));
        }
        if let Some(pred) = self.properties.literal_array.get(column) {
            return Some((pred.as_str(), PropertyType::LiteralArray));
        }
        if let Some(pred) = self.properties.plain_literal.get(column) {
            return Some((pred.as_str(), PropertyType::PlainLiteral));
        }
        if let Some(pred) = self.properties.bool_literal.get(column) {
            return Some((pred.as_str(), PropertyType::BoolLiteral));
        }
        if let Some(pred) = self.properties.int_literal.get(column) {
            return Some((pred.as_str(), PropertyType::IntLiteral));
        }
        if let Some(pred) = self.properties.double_literal.get(column) {
            return Some((pred.as_str(), PropertyType::DoubleLiteral));
        }
        None
    }
}

pub fn load_config(path: Option<impl AsRef<Path>>) -> Result<PropertyConfig, crate::error::Error> {
    let content = match path {
        Some(p) => std::fs::read_to_string(p.as_ref())?,
        None => include_str!("../config/monarch_properties.toml").to_string(),
    };
    Ok(toml::from_str(&content)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_property_lookup() {
        let config = PropertyConfig {
            properties: Properties {
                uri: [("category".into(), "https://w3id.org/biolink/vocab/category".into())]
                    .into_iter()
                    .collect(),
                uri_array: HashMap::new(),
                literal: [("name".into(), "http://www.w3.org/2000/01/rdf-schema#label".into())]
                    .into_iter()
                    .collect(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            },
            edge_properties: None,
        };

        let (pred, ptype) = config.get_predicate("category").unwrap();
        assert_eq!(pred, "https://w3id.org/biolink/vocab/category");
        assert_eq!(ptype, PropertyType::Uri);

        let (pred, ptype) = config.get_predicate("name").unwrap();
        assert_eq!(pred, "http://www.w3.org/2000/01/rdf-schema#label");
        assert_eq!(ptype, PropertyType::Literal);

        assert!(config.get_predicate("unknown").is_none());
    }
}
