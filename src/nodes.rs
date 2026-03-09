use crate::arrow_reader::{get_column_names, get_string_array_value, get_string_value};
use crate::config::{PropertyConfig, PropertyType};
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

pub fn convert_batches_to_ntriples(
    batches: impl Iterator<Item = RecordBatch>,
    expander: &CurieExpander,
    config: &PropertyConfig,
    output_path: &Path,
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
        triple_count += process_batch(&batch, expander, config, &mut writer)?;
    }

    writer.flush()?;
    Ok(triple_count)
}

fn process_batch(
    batch: &RecordBatch,
    expander: &CurieExpander,
    config: &PropertyConfig,
    writer: &mut impl Write,
) -> Result<u64, crate::error::Error> {
    let mut count: u64 = 0;
    let columns = get_column_names(batch);

    for row in 0..batch.num_rows() {
        let subject_id = match get_string_value(batch, "id", row) {
            Some(id) => id,
            None => continue,
        };

        let subject_uri = match expander.expand_or_passthrough(&subject_id) {
            Some(uri) => uri,
            None => continue,
        };

        for column in &columns {
            if *column == "id" {
                continue;
            }

            if let Some((predicate_str, prop_type)) = config.get_predicate(column) {
                match prop_type {
                    PropertyType::Uri => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            if let Some(object_uri) = expander.expand_or_passthrough(&value) {
                                write_uri_triple(writer, &subject_uri, predicate_str, &object_uri)?;
                                count += 1;
                            }
                        }
                    }
                    PropertyType::Literal => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            write_typed_literal_triple(
                                writer,
                                &subject_uri,
                                predicate_str,
                                &value,
                                XSD_STRING,
                            )?;
                            count += 1;
                        }
                    }
                    PropertyType::PlainLiteral => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            write_plain_literal_triple(
                                writer,
                                &subject_uri,
                                predicate_str,
                                &value,
                            )?;
                            count += 1;
                        }
                    }
                    PropertyType::BoolLiteral => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            write_typed_literal_triple(
                                writer,
                                &subject_uri,
                                predicate_str,
                                &value,
                                XSD_BOOLEAN,
                            )?;
                            count += 1;
                        }
                    }
                    PropertyType::IntLiteral => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            write_typed_literal_triple(
                                writer,
                                &subject_uri,
                                predicate_str,
                                &value,
                                XSD_INTEGER,
                            )?;
                            count += 1;
                        }
                    }
                    PropertyType::DoubleLiteral => {
                        if let Some(value) = get_string_value(batch, column, row) {
                            write_typed_literal_triple(
                                writer,
                                &subject_uri,
                                predicate_str,
                                &value,
                                XSD_DOUBLE,
                            )?;
                            count += 1;
                        }
                    }
                    PropertyType::UriArray => {
                        if let Some(values) = get_string_array_value(batch, column, row) {
                            for value in values {
                                if let Some(object_uri) = expander.expand_or_passthrough(&value) {
                                    write_uri_triple(
                                        writer,
                                        &subject_uri,
                                        predicate_str,
                                        &object_uri,
                                    )?;
                                    count += 1;
                                }
                            }
                        }
                    }
                    PropertyType::LiteralArray => {
                        if let Some(values) = get_string_array_value(batch, column, row) {
                            for value in values {
                                write_typed_literal_triple(
                                    writer,
                                    &subject_uri,
                                    predicate_str,
                                    &value,
                                    XSD_STRING,
                                )?;
                                count += 1;
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Properties;
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{Field, Schema};
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Helper: build a RecordBatch from column specs.
    /// Each column is (name, values) for scalars, or use the list helper below.
    fn make_node_batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, arr)| Field::new(*name, arr.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays: Vec<ArrayRef> = columns.into_iter().map(|(_, arr)| arr).collect();
        RecordBatch::try_new(schema, arrays).unwrap()
    }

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

    fn monarch_expander() -> CurieExpander {
        CurieExpander::new([
            ("APO".into(), "http://purl.obolibrary.org/obo/APO_".into()),
            ("BFO".into(), "http://purl.obolibrary.org/obo/BFO_".into()),
            ("BSPO".into(), "http://purl.obolibrary.org/obo/BSPO_".into()),
            (
                "MONDO".into(),
                "http://purl.obolibrary.org/obo/MONDO_".into(),
            ),
            ("HP".into(), "http://purl.obolibrary.org/obo/HP_".into()),
            (
                "biolink".into(),
                "https://w3id.org/biolink/vocab/".into(),
            ),
            ("uuid".into(), "urn:uuid:".into()),
        ])
    }

    /// Config matching the default monarch_properties.toml
    fn monarch_config() -> PropertyConfig {
        PropertyConfig {
            properties: Properties {
                uri: [
                    ("category", "https://w3id.org/biolink/vocab/category"),
                    ("type", "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"),
                    ("in_taxon", "https://w3id.org/biolink/vocab/in_taxon"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                uri_array: [
                    ("same_as", "http://www.w3.org/2002/07/owl#sameAs"),
                    ("has_gene", "https://w3id.org/biolink/vocab/has_gene"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                literal: [
                    ("name", "http://www.w3.org/2000/01/rdf-schema#label"),
                    ("description", "http://purl.org/dc/terms/description"),
                    ("provided_by", "https://w3id.org/biolink/vocab/provided_by"),
                    ("namespace", "https://w3id.org/biolink/vocab/namespace"),
                    ("symbol", "https://w3id.org/biolink/vocab/symbol"),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                literal_array: [
                    ("synonym", "https://w3id.org/biolink/vocab/synonym"),
                    (
                        "exact_synonym",
                        "http://www.geneontology.org/formats/oboInOwl#hasExactSynonym",
                    ),
                    (
                        "narrow_synonym",
                        "http://www.geneontology.org/formats/oboInOwl#hasNarrowSynonym",
                    ),
                    (
                        "related_synonym",
                        "http://www.geneontology.org/formats/oboInOwl#hasRelatedSynonym",
                    ),
                    (
                        "xref",
                        "http://www.geneontology.org/formats/oboInOwl#hasDbXref",
                    ),
                ]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
                plain_literal: HashMap::new(),
                bool_literal: HashMap::new(),
                int_literal: HashMap::new(),
                double_literal: HashMap::new(),
            },
            edge_properties: None,
        }
    }

    fn serialize_nodes(batch: &RecordBatch, expander: &CurieExpander, config: &PropertyConfig) -> String {
        let mut buf = Vec::new();
        process_batch(batch, expander, config, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    // -----------------------------------------------------------------------
    // Golden-expectation tests based on golden-monarch-kg.nt
    // -----------------------------------------------------------------------

    /// Golden: APO:0000152 — minimal node with only category, provided_by, namespace
    /// Verifies that basic node properties produce correct triples.
    ///
    /// From golden-monarch-kg.nt:
    ///   <http://purl.obolibrary.org/obo/APO_0000152> <biolink:category> <biolink:NamedThing> .
    ///   <http://purl.obolibrary.org/obo/APO_0000152> <UNKNOWN/file_source> "phenio_nodes"^^<xsd:string> .
    ///   <http://purl.obolibrary.org/obo/APO_0000152> <biolink:provided_by> "phenio_nodes"^^<xsd:string> .
    ///   <http://purl.obolibrary.org/obo/APO_0000152> <UNKNOWN/namespace> "APO"^^<xsd:string> .
    #[test]
    fn test_golden_node_apo_0000152_basic_properties() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("APO:0000152")])),
            ("category", string_col(vec![Some("biolink:NamedThing")])),
            ("provided_by", string_col(vec![Some("phenio_nodes")])),
            ("namespace", string_col(vec![Some("APO")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());

        // Category should be a URI
        assert!(
            output.contains("<http://purl.obolibrary.org/obo/APO_0000152> <https://w3id.org/biolink/vocab/category> <https://w3id.org/biolink/vocab/NamedThing> .\n"),
            "category triple mismatch.\nGot:\n{output}"
        );

        // provided_by should be a typed literal with xsd:string
        assert!(
            output.contains("<http://purl.obolibrary.org/obo/APO_0000152> <https://w3id.org/biolink/vocab/provided_by> \"phenio_nodes\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "provided_by should have ^^<xsd:string> type.\nGot:\n{output}"
        );
    }

    /// Golden: BSPO:0000013 — node with synonyms (both biolink:synonym and oboInOwl types)
    ///
    /// From golden-monarch-kg.nt:
    ///   <BSPO_0000013> <biolink:synonym> "A-P axis"^^<xsd:string> .
    ///   <BSPO_0000013> <oboInOwl#hasExactSynonym> "A-P axis"^^<xsd:string> .
    ///   <BSPO_0000013> <oboInOwl#hasNarrowSynonym> "cephalocaudal axis"^^<xsd:string> .
    ///   <BSPO_0000013> <oboInOwl#hasRelatedSynonym> "longitudinal axis"^^<xsd:string> .
    #[test]
    fn test_golden_node_bspo_0000013_synonyms() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("BSPO:0000013")])),
            (
                "synonym",
                string_list_col(vec![Some(vec![
                    "A-P axis",
                    "AP axis",
                    "anteroposterior axis",
                ])]),
            ),
            (
                "exact_synonym",
                string_list_col(vec![Some(vec![
                    "A-P axis",
                    "AP axis",
                    "anteroposterior axis",
                ])]),
            ),
            (
                "narrow_synonym",
                string_list_col(vec![Some(vec![
                    "cephalocaudal axis",
                    "craniocaudal axis",
                ])]),
            ),
            (
                "related_synonym",
                string_list_col(vec![Some(vec!["longitudinal axis"])]),
            ),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());

        // biolink:synonym array items (xsd:string typed)
        assert!(
            output.contains("<https://w3id.org/biolink/vocab/synonym> \"A-P axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "biolink:synonym 'A-P axis' should have xsd:string.\nGot:\n{output}"
        );
        assert!(
            output.contains("<https://w3id.org/biolink/vocab/synonym> \"AP axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "biolink:synonym 'AP axis' should have xsd:string.\nGot:\n{output}"
        );

        // oboInOwl:hasExactSynonym (xsd:string typed)
        assert!(
            output.contains("<http://www.geneontology.org/formats/oboInOwl#hasExactSynonym> \"A-P axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "hasExactSynonym should have xsd:string.\nGot:\n{output}"
        );

        // oboInOwl:hasNarrowSynonym (xsd:string typed)
        assert!(
            output.contains("<http://www.geneontology.org/formats/oboInOwl#hasNarrowSynonym> \"cephalocaudal axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "hasNarrowSynonym should have xsd:string.\nGot:\n{output}"
        );

        // oboInOwl:hasRelatedSynonym (xsd:string typed)
        assert!(
            output.contains("<http://www.geneontology.org/formats/oboInOwl#hasRelatedSynonym> \"longitudinal axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "hasRelatedSynonym should have xsd:string.\nGot:\n{output}"
        );
    }

    /// Golden: node with name and description — basic literal properties
    #[test]
    fn test_golden_node_with_label_and_description() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("BSPO:0000013")])),
            ("name", string_col(vec![Some("anterior-posterior axis")])),
            (
                "description",
                string_col(vec![Some(
                    "An axis that extends through an organism from head end to opposite end of body or tail.",
                )]),
            ),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());

        assert!(
            output.contains("<http://www.w3.org/2000/01/rdf-schema#label> \"anterior-posterior axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "rdfs:label should have xsd:string.\nGot:\n{output}"
        );
        assert!(
            output.contains("<http://purl.org/dc/terms/description> \"An axis that extends through an organism from head end to opposite end of body or tail.\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "dcterms:description should have xsd:string.\nGot:\n{output}"
        );
    }

    /// Test that newlines in literals are properly escaped
    #[test]
    fn test_literal_escaping() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![Some("Line1\nLine2")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());
        assert!(
            output.contains("Line1\\nLine2"),
            "Newline not escaped.\nGot:\n{output}"
        );
    }

    /// Test that columns not in config are silently skipped (no triples emitted)
    #[test]
    fn test_unknown_columns_skipped() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("APO:0000152")])),
            ("iri", string_col(vec![Some("http://purl.obolibrary.org/obo/APO_0000152")])),
            ("file_source", string_col(vec![Some("phenio_nodes")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());

        // Currently file_source is not in config, so no triples should be emitted for it.
        // NOTE: The golden file DOES include file_source triples using UNKNOWN namespace.
        // This test documents current behavior; update when file_source support is added.
        assert!(
            !output.contains("file_source"),
            "file_source should not appear (not in config).\nGot:\n{output}"
        );

        // 'iri' is always skipped in nodes (like 'id')
        // Currently it's just not in config, so it won't appear either
        assert!(output.is_empty(), "No triples expected for unknown columns.\nGot:\n{output}");
    }

    /// Test that null values don't produce triples
    #[test]
    fn test_null_values_skipped() {
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![None])),
            ("category", string_col(vec![None])),
            ("synonym", string_list_col(vec![None])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());
        assert!(output.is_empty(), "No triples expected for null values.\nGot:\n{output}");
    }

    /// Test multiple nodes in a single batch
    #[test]
    fn test_multiple_nodes_in_batch() {
        let batch = make_node_batch(vec![
            (
                "id",
                string_col(vec![Some("MONDO:0000001"), Some("HP:0000001")]),
            ),
            (
                "name",
                string_col(vec![Some("disease or disorder"), Some("All")]),
            ),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &monarch_config());

        assert!(output.contains("MONDO_0000001"), "MONDO node missing");
        assert!(output.contains("HP_0000001"), "HP node missing");
        assert!(output.contains("\"disease or disorder\""), "MONDO label missing");
        assert!(output.contains("\"All\""), "HP label missing");
    }
}
