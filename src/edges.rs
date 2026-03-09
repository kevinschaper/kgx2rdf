use crate::arrow_reader::{get_string_array_value, get_string_value};
use crate::config::PropertyConfig;
use crate::curie::CurieExpander;
use crate::ntriples::{
    write_plain_literal_triple, write_typed_literal_triple, write_uri_triple, XSD_BOOLEAN,
    XSD_DOUBLE, XSD_INTEGER, XSD_STRING,
};
use arrow::record_batch::RecordBatch;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const RDF_SUBJECT: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#subject";
const RDF_PREDICATE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate";
const RDF_OBJECT: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#object";
const BIOLINK_ASSOCIATION: &str = "https://w3id.org/biolink/vocab/Association";
const BIOLINK_KNOWLEDGE_SOURCE: &str = "https://w3id.org/biolink/vocab/knowledge_source";
const DEFAULT_KNOWLEDGE_SOURCE: &str = "Graph";
const DEFAULT_NAMESPACE: &str = "https://www.example.org/UNKNOWN/";

pub fn convert_batches_to_ntriples(
    batches: impl Iterator<Item = RecordBatch>,
    expander: &CurieExpander,
    config: &PropertyConfig,
    output_path: &Path,
    reify: bool,
) -> Result<u64, crate::error::Error> {
    let file = File::create(output_path)?;
    let mut writer: Box<dyn Write> = if output_path.extension().map_or(false, |e| e == "gz") {
        Box::new(BufWriter::with_capacity(
            1024 * 1024,
            GzEncoder::new(file, Compression::default()),
        ))
    } else {
        Box::new(BufWriter::with_capacity(1024 * 1024, file))
    };

    let mut triple_count: u64 = 0;

    for batch in batches {
        triple_count += process_edge_batch(&batch, expander, config, reify, &mut writer)?;
    }

    writer.flush()?;
    Ok(triple_count)
}

/// Resolve an edge ID to a URI string.
/// - CURIEs (e.g., "uuid:xxx") are expanded via the prefix map
/// - Full URIs (http://, https://, urn:) pass through
/// - Bare identifiers (e.g., raw UUIDs) get the DEFAULT_NAMESPACE prefix
fn resolve_edge_id(expander: &CurieExpander, edge_id: &str) -> String {
    match expander.expand_or_passthrough(edge_id) {
        Some(u) => u,
        None => format!("{}{}", DEFAULT_NAMESPACE, edge_id),
    }
}

fn process_edge_batch(
    batch: &RecordBatch,
    expander: &CurieExpander,
    config: &PropertyConfig,
    reify: bool,
    writer: &mut impl Write,
) -> Result<u64, crate::error::Error> {
    let mut count: u64 = 0;

    for row in 0..batch.num_rows() {
        let edge_id = match get_string_value(batch, "id", row) {
            Some(id) => id,
            None => continue,
        };
        let subject = match get_string_value(batch, "subject", row) {
            Some(s) => s,
            None => continue,
        };
        let predicate = match get_string_value(batch, "predicate", row) {
            Some(p) => p,
            None => continue,
        };
        let object = match get_string_value(batch, "object", row) {
            Some(o) => o,
            None => continue,
        };

        let subject_uri = match expander.expand_or_passthrough(&subject) {
            Some(u) => u,
            None => continue,
        };
        let predicate_uri = match expander.expand_or_passthrough(&predicate) {
            Some(u) => u,
            None => continue,
        };
        let object_uri = match expander.expand_or_passthrough(&object) {
            Some(u) => u,
            None => continue,
        };

        if reify {
            let edge_uri_str = resolve_edge_id(expander, &edge_id);

            // rdf:subject, rdf:predicate, rdf:object
            write_uri_triple(writer, &edge_uri_str, RDF_SUBJECT, &subject_uri)?;
            count += 1;
            write_uri_triple(writer, &edge_uri_str, RDF_PREDICATE, &predicate_uri)?;
            count += 1;
            write_uri_triple(writer, &edge_uri_str, RDF_OBJECT, &object_uri)?;
            count += 1;

            // Additional edge properties from config
            if let Some(edge_config) = &config.edge_properties {
                // Scalar URI properties
                for (column, pred_str) in &edge_config.uri {
                    if let Some(value) = get_string_value(batch, column, row) {
                        let expanded = expander
                            .expand_or_passthrough(&value)
                            .unwrap_or_else(|| format!("{}{}", DEFAULT_NAMESPACE, value));
                        write_uri_triple(writer, &edge_uri_str, pred_str, &expanded)?;
                        count += 1;
                    }
                }

                // Array URI properties
                for (column, pred_str) in &edge_config.uri_array {
                    if let Some(values) = get_string_array_value(batch, column, row) {
                        for value in values {
                            let expanded = expander
                                .expand_or_passthrough(&value)
                                .unwrap_or_else(|| format!("{}{}", DEFAULT_NAMESPACE, value));
                            write_uri_triple(writer, &edge_uri_str, pred_str, &expanded)?;
                            count += 1;
                        }
                    }
                }

                // Scalar literal properties (xsd:string typed)
                for (column, pred_str) in &edge_config.literal {
                    if let Some(value) = get_string_value(batch, column, row) {
                        write_typed_literal_triple(
                            writer,
                            &edge_uri_str,
                            pred_str,
                            &value,
                            XSD_STRING,
                        )?;
                        count += 1;
                    }
                }

                // Array literal properties (xsd:string typed)
                for (column, pred_str) in &edge_config.literal_array {
                    if let Some(values) = get_string_array_value(batch, column, row) {
                        for value in values {
                            write_typed_literal_triple(
                                writer,
                                &edge_uri_str,
                                pred_str,
                                &value,
                                XSD_STRING,
                            )?;
                            count += 1;
                        }
                    }
                }

                // Plain literal properties (no type annotation — enum types)
                for (column, pred_str) in &edge_config.plain_literal {
                    if let Some(value) = get_string_value(batch, column, row) {
                        write_plain_literal_triple(writer, &edge_uri_str, pred_str, &value)?;
                        count += 1;
                    }
                }

                // Boolean literal properties (xsd:boolean)
                for (column, pred_str) in &edge_config.bool_literal {
                    if let Some(value) = get_string_value(batch, column, row) {
                        write_typed_literal_triple(
                            writer,
                            &edge_uri_str,
                            pred_str,
                            &value,
                            XSD_BOOLEAN,
                        )?;
                        count += 1;
                    }
                }

                // Integer literal properties (xsd:integer)
                for (column, pred_str) in &edge_config.int_literal {
                    if let Some(value) = get_string_value(batch, column, row) {
                        write_typed_literal_triple(
                            writer,
                            &edge_uri_str,
                            pred_str,
                            &value,
                            XSD_INTEGER,
                        )?;
                        count += 1;
                    }
                }

                // Double literal properties (xsd:double)
                for (column, pred_str) in &edge_config.double_literal {
                    if let Some(value) = get_string_value(batch, column, row) {
                        write_typed_literal_triple(
                            writer,
                            &edge_uri_str,
                            pred_str,
                            &value,
                            XSD_DOUBLE,
                        )?;
                        count += 1;
                    }
                }
            }

            // Default knowledge_source: "Graph" if not explicitly provided
            // (matches kgx behavior from infores.py default_provenance)
            if get_string_value(batch, "knowledge_source", row).is_none() {
                write_typed_literal_triple(
                    writer,
                    &edge_uri_str,
                    BIOLINK_KNOWLEDGE_SOURCE,
                    DEFAULT_KNOWLEDGE_SOURCE,
                    XSD_STRING,
                )?;
                count += 1;
            }

            // rdf:type biolink:Association (last, matching golden output order)
            write_uri_triple(writer, &edge_uri_str, RDF_TYPE, BIOLINK_ASSOCIATION)?;
            count += 1;
        }

        // Direct triple: subject predicate object (written after reification, matching golden)
        write_uri_triple(writer, &subject_uri, &predicate_uri, &object_uri)?;
        count += 1;
    }

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{EdgeProperties, Properties};
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{Field, Schema};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn string_col(values: Vec<Option<&str>>) -> ArrayRef {
        Arc::new(StringArray::from(values))
    }

    fn string_list_col(values: Vec<Option<Vec<&str>>>) -> ArrayRef {
        let mut builder = arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());
        for val in values {
            match val {
                Some(items) => {
                    for item in items {
                        builder.values().append_value(item);
                    }
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        Arc::new(builder.finish())
    }

    fn make_edge_batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, arr)| Field::new(*name, arr.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays: Vec<ArrayRef> = columns.into_iter().map(|(_, arr)| arr).collect();
        RecordBatch::try_new(schema, arrays).unwrap()
    }

    fn monarch_expander() -> CurieExpander {
        CurieExpander::new([
            ("APO".into(), "http://purl.obolibrary.org/obo/APO_".into()),
            ("BFO".into(), "http://purl.obolibrary.org/obo/BFO_".into()),
            (
                "UPHENO".into(),
                "http://purl.obolibrary.org/obo/UPHENO_".into(),
            ),
            (
                "MONDO".into(),
                "http://purl.obolibrary.org/obo/MONDO_".into(),
            ),
            ("HP".into(), "http://purl.obolibrary.org/obo/HP_".into()),
            ("ZP".into(), "http://purl.obolibrary.org/obo/ZP_".into()),
            (
                "ZFIN".into(),
                "http://identifiers.org/zfin/".into(),
            ),
            (
                "FYPO".into(),
                "http://purl.obolibrary.org/obo/FYPO_".into(),
            ),
            (
                "biolink".into(),
                "https://w3id.org/biolink/vocab/".into(),
            ),
            ("uuid".into(), "urn:uuid:".into()),
        ])
    }

    fn minimal_edge_config() -> PropertyConfig {
        PropertyConfig {
            properties: Properties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: HashMap::new(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            },
            edge_properties: Some(EdgeProperties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: HashMap::new(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            }),
        }
    }

    fn monarch_edge_config() -> PropertyConfig {
        PropertyConfig {
            properties: Properties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: HashMap::new(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            },
            edge_properties: Some(EdgeProperties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: [
                    ("primary_knowledge_source", "https://w3id.org/biolink/vocab/primary_knowledge_source"),
                    ("provided_by", "https://w3id.org/biolink/vocab/provided_by"),
                    ("knowledge_source", "https://w3id.org/biolink/vocab/knowledge_source"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                literal_array: [
                    ("aggregator_knowledge_source", "https://w3id.org/biolink/vocab/aggregator_knowledge_source"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                plain_literal: [
                    ("agent_type", "https://w3id.org/biolink/vocab/agent_type"),
                    ("knowledge_level", "https://w3id.org/biolink/vocab/knowledge_level"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            }),
        }
    }

    fn serialize_edges(
        batch: &RecordBatch,
        expander: &CurieExpander,
        config: &PropertyConfig,
        reify: bool,
    ) -> String {
        let mut buf = Vec::new();
        process_edge_batch(batch, expander, config, reify, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    // -----------------------------------------------------------------------
    // Basic edge tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_edge_direct_triple_no_reify() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &minimal_edge_config(), false);

        assert_eq!(
            output.trim(),
            "<http://purl.obolibrary.org/obo/MONDO_0000001> <https://w3id.org/biolink/vocab/has_phenotype> <http://purl.obolibrary.org/obo/HP_0000001> .",
            "Direct triple mismatch.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_edge_reification_basic_structure() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &minimal_edge_config(), true);

        // Should produce 6 triples: 1 direct + 4 reification (subject, predicate, object, type)
        // + 1 default knowledge_source "Graph"
        let lines: Vec<&str> = output.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 6, "Expected 6 triples.\nGot:\n{output}");

        // Reification node should use expanded UUID
        assert!(
            output.contains("<urn:uuid:edge1>"),
            "Edge URI should be <urn:uuid:edge1>.\nGot:\n{output}"
        );

        // rdf:type biolink:Association
        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <https://w3id.org/biolink/vocab/Association>"),
            "rdf:type Association missing.\nGot:\n{output}"
        );

        // rdf:subject
        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#subject> <http://purl.obolibrary.org/obo/MONDO_0000001>"),
            "rdf:subject missing.\nGot:\n{output}"
        );

        // rdf:predicate
        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate> <https://w3id.org/biolink/vocab/has_phenotype>"),
            "rdf:predicate missing.\nGot:\n{output}"
        );

        // rdf:object
        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#object> <http://purl.obolibrary.org/obo/HP_0000001>"),
            "rdf:object missing.\nGot:\n{output}"
        );

        // Direct triple should also be present (at end)
        assert!(
            output.contains("<http://purl.obolibrary.org/obo/MONDO_0000001> <https://w3id.org/biolink/vocab/has_phenotype> <http://purl.obolibrary.org/obo/HP_0000001>"),
            "Direct triple missing.\nGot:\n{output}"
        );
    }

    // -----------------------------------------------------------------------
    // Golden-expectation: UUID handling
    // -----------------------------------------------------------------------

    /// Golden: edge with `urn:uuid:xxx` ID should be preserved as-is.
    /// DuckDB id: "urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c"
    /// Golden output: <urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c>
    ///
    /// BUG: kgx2rdf currently produces <urn:uuid:urn:uuid:xxx> (double-wrapped)
    /// because `is_curie` rejects multi-colon values, expand_or_passthrough
    /// returns None, and the fallback prepends "urn:uuid:" again.
    #[test]
    fn test_golden_edge_urn_uuid_preserved() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:subclass_of")])),
            ("object", string_col(vec![Some("UPHENO:7000004")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &minimal_edge_config(), true);

        // Golden expectation: urn:uuid: prefix preserved, NOT double-wrapped
        assert!(
            output.contains("<urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c>"),
            "urn:uuid: should be preserved as-is, not double-wrapped.\nGot:\n{output}"
        );
        assert!(
            !output.contains("urn:uuid:urn:uuid:"),
            "Double-wrapped urn:uuid: detected!\nGot:\n{output}"
        );
    }

    /// Golden: edge with `uuid:xxx` CURIE ID should expand to `urn:uuid:xxx`.
    /// DuckDB id: "uuid:d96679d2-175f-11f1-a958-edb5bb5dd199"
    /// Golden output: <urn:uuid:d96679d2-175f-11f1-a958-edb5bb5dd199>
    #[test]
    fn test_golden_edge_uuid_curie_expansion() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:d96679d2-175f-11f1-a958-edb5bb5dd199")])),
            ("subject", string_col(vec![Some("ZFIN:ZDB-GENE-210324-7")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("ZP:0012643")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &minimal_edge_config(), true);

        assert!(
            output.contains("<urn:uuid:d96679d2-175f-11f1-a958-edb5bb5dd199>"),
            "uuid: CURIE should expand to urn:uuid:.\nGot:\n{output}"
        );
        assert!(
            !output.contains("urn:uuid:uuid:"),
            "Should not have urn:uuid:uuid: double prefix.\nGot:\n{output}"
        );
    }

    /// Golden: edge with bare UUID ID (no prefix) should use DEFAULT_NAMESPACE.
    /// DuckDB id: "e8a2e768-0042-11f0-8d45-6045bd4c917b"
    /// Golden output: <https://www.example.org/UNKNOWN/e8a2e768-0042-11f0-8d45-6045bd4c917b>
    ///
    /// BUG: kgx2rdf currently prepends "urn:uuid:" for unknown IDs.
    #[test]
    fn test_golden_edge_bare_uuid_default_namespace() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("e8a2e768-0042-11f0-8d45-6045bd4c917b")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:homologous_to")])),
            ("object", string_col(vec![Some("FYPO:0000340")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &minimal_edge_config(), true);

        // Golden expectation: bare UUID maps to DEFAULT_NAMESPACE
        assert!(
            output.contains("<https://www.example.org/UNKNOWN/e8a2e768-0042-11f0-8d45-6045bd4c917b>"),
            "Bare UUID should map to UNKNOWN namespace.\nGot:\n{output}"
        );
    }

    // -----------------------------------------------------------------------
    // Golden-expectation: edge with all properties
    // -----------------------------------------------------------------------

    /// Golden: full edge urn:uuid:d9f7021c-... with all reification properties
    ///
    /// From golden-monarch-kg.nt:
    ///   <urn:uuid:d9f7021c-...> rdf:subject <APO_0000152> .
    ///   <urn:uuid:d9f7021c-...> rdf:predicate <biolink:subclass_of> .
    ///   <urn:uuid:d9f7021c-...> rdf:object <UPHENO_7000004> .
    ///   <urn:uuid:d9f7021c-...> biolink:agent_type "not_provided" .
    ///   <urn:uuid:d9f7021c-...> biolink:aggregator_knowledge_source "infores:monarchinitiative"^^xsd:string .
    ///   <urn:uuid:d9f7021c-...> biolink:aggregator_knowledge_source "infores:phenio"^^xsd:string .
    ///   <urn:uuid:d9f7021c-...> biolink:knowledge_level "not_provided" .
    ///   <urn:uuid:d9f7021c-...> biolink:primary_knowledge_source "infores:upheno"^^xsd:string .
    ///   <urn:uuid:d9f7021c-...> UNKNOWN/file_source "phenio_edges"^^xsd:string .
    ///   <urn:uuid:d9f7021c-...> biolink:provided_by "phenio_edges"^^xsd:string .
    ///   <urn:uuid:d9f7021c-...> rdf:type <biolink:Association> .
    #[test]
    fn test_golden_edge_with_reification_properties() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:subclass_of")])),
            ("object", string_col(vec![Some("UPHENO:7000004")])),
            ("primary_knowledge_source", string_col(vec![Some("infores:upheno")])),
            ("provided_by", string_col(vec![Some("phenio_edges")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &monarch_edge_config(), true);

        // Direct triple
        assert!(
            output.contains("<http://purl.obolibrary.org/obo/APO_0000152> <https://w3id.org/biolink/vocab/subclass_of> <http://purl.obolibrary.org/obo/UPHENO_7000004>"),
            "Direct triple missing.\nGot:\n{output}"
        );

        // primary_knowledge_source as xsd:string typed literal on reified node
        assert!(
            output.contains("primary_knowledge_source> \"infores:upheno\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "primary_knowledge_source should have xsd:string.\nGot:\n{output}"
        );

        // provided_by as xsd:string typed literal on reified node
        assert!(
            output.contains("provided_by> \"phenio_edges\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "provided_by should have xsd:string.\nGot:\n{output}"
        );
    }

    /// Golden: edge category should NOT appear on reified node.
    /// kgx deletes category in reify() and sets type = biolink:Association instead.
    /// We achieve this by not including category in the edge config.
    #[test]
    fn test_golden_edge_category_not_on_reified_node() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("category", string_col(vec![Some("biolink:GeneToPhenotypicFeatureAssociation")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &monarch_edge_config(), true);

        // rdf:type should always be biolink:Association (hardcoded)
        assert!(
            output.contains("rdf-syntax-ns#type> <https://w3id.org/biolink/vocab/Association>"),
            "rdf:type Association missing.\nGot:\n{output}"
        );

        // Category should NOT appear on the reified node
        let category_on_reified = output.lines().any(|line| {
            line.contains("urn:uuid:edge1") && line.contains("biolink/vocab/category")
        });
        assert!(
            !category_on_reified,
            "Category should not appear on reified node (golden behavior).\nGot:\n{output}"
        );
    }

    /// Test that aggregator_knowledge_source array values each produce a triple
    #[test]
    fn test_edge_array_property_on_reified_node() {
        // aggregator_knowledge_source is VARCHAR[] in DuckDB
        // Currently the edge config only handles scalar literals via get_string_value.
        // This test documents that array edge properties need support.
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("aggregator_knowledge_source", string_list_col(vec![Some(vec!["infores:monarchinitiative", "infores:phenio"])])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &monarch_edge_config(), true);

        // Golden: each array element should produce a separate xsd:string typed triple
        assert!(
            output.contains("aggregator_knowledge_source> \"infores:monarchinitiative\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "First aggregator_knowledge_source should have xsd:string.\nGot:\n{output}"
        );
        assert!(
            output.contains("aggregator_knowledge_source> \"infores:phenio\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "Second aggregator_knowledge_source should have xsd:string.\nGot:\n{output}"
        );
    }

    /// Golden: agent_type and knowledge_level are plain literals (no xsd:string)
    /// These are enum-typed properties in the biolink model.
    #[test]
    fn test_golden_edge_plain_literal_enum_types() {
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("agent_type", string_col(vec![Some("not_provided")])),
            ("knowledge_level", string_col(vec![Some("not_provided")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &monarch_edge_config(), true);

        // agent_type should be a plain literal (no ^^<xsd:string>)
        assert!(
            output.contains("agent_type> \"not_provided\" ."),
            "agent_type should be plain literal.\nGot:\n{output}"
        );

        // knowledge_level should be a plain literal (no ^^<xsd:string>)
        assert!(
            output.contains("knowledge_level> \"not_provided\" ."),
            "knowledge_level should be plain literal.\nGot:\n{output}"
        );
    }

    /// Golden: negated uses xsd:boolean, has_count uses xsd:integer,
    /// has_percentage uses xsd:double
    #[test]
    fn test_golden_edge_typed_literals() {
        let config = PropertyConfig {
            properties: Properties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: HashMap::new(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            },
            edge_properties: Some(EdgeProperties {
                uri: HashMap::new(),
                uri_array: HashMap::new(),
                literal: HashMap::new(),
                literal_array: HashMap::new(),
                plain_literal: HashMap::new(),
                bool_literal: [
                    ("negated", "https://w3id.org/biolink/vocab/negated"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                int_literal: [
                    ("has_count", "https://w3id.org/biolink/vocab/has_count"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                double_literal: [
                    ("has_percentage", "https://w3id.org/biolink/vocab/has_percentage"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            }),
        };

        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("negated", string_col(vec![Some("true")])),
            ("has_count", string_col(vec![Some("30")])),
            ("has_percentage", string_col(vec![Some("100.0")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &config, true);

        // negated should be xsd:boolean
        assert!(
            output.contains("negated> \"true\"^^<http://www.w3.org/2001/XMLSchema#boolean>"),
            "negated should have xsd:boolean.\nGot:\n{output}"
        );

        // has_count should be xsd:integer
        assert!(
            output.contains("has_count> \"30\"^^<http://www.w3.org/2001/XMLSchema#integer>"),
            "has_count should have xsd:integer.\nGot:\n{output}"
        );

        // has_percentage should be xsd:double
        assert!(
            output.contains("has_percentage> \"100.0\"^^<http://www.w3.org/2001/XMLSchema#double>"),
            "has_percentage should have xsd:double.\nGot:\n{output}"
        );
    }
}
