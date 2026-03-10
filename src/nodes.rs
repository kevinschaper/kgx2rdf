use crate::arrow_reader::{get_column_names, get_string_array_value, get_string_value};
use crate::config::PropertyType;
use crate::curie::CurieExpander;
use crate::ntriples::{
    write_plain_literal_triple, write_typed_literal_triple, write_uri_triple, XSD_BOOLEAN,
    XSD_DOUBLE, XSD_INTEGER, XSD_STRING,
};
use crate::schema::BiolinkSchema;
use arrow::record_batch::RecordBatch;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

pub fn convert_batches_to_ntriples(
    batches: impl Iterator<Item = RecordBatch>,
    expander: &CurieExpander,
    schema: &mut BiolinkSchema,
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
        triple_count += process_batch(&batch, expander, schema, &mut writer)?;
    }

    writer.flush()?;
    Ok(triple_count)
}

fn process_batch(
    batch: &RecordBatch,
    expander: &CurieExpander,
    schema: &mut BiolinkSchema,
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

            if let Some((predicate_str, prop_type)) = schema.get_predicate(column) {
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
                        } else if let Some(value) = get_string_value(batch, column, row) {
                            // Fallback: schema says multivalued but column is scalar
                            if let Some(object_uri) = expander.expand_or_passthrough(&value) {
                                write_uri_triple(writer, &subject_uri, predicate_str, &object_uri)?;
                                count += 1;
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
                        } else if let Some(value) = get_string_value(batch, column, row) {
                            // Fallback: schema says multivalued but column is scalar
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

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util;
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    /// Helper: build a RecordBatch from column specs.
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

    fn serialize_nodes(batch: &RecordBatch, expander: &CurieExpander, schema: &mut BiolinkSchema) -> String {
        let mut buf = Vec::new();
        process_batch(batch, expander, schema, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    // -----------------------------------------------------------------------
    // Golden-expectation tests based on golden-monarch-kg.nt
    // -----------------------------------------------------------------------

    #[test]
    fn test_golden_node_apo_0000152_basic_properties() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("APO:0000152")])),
            ("category", string_col(vec![Some("biolink:NamedThing")])),
            ("provided_by", string_col(vec![Some("phenio_nodes")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);

        assert!(
            output.contains("<http://purl.obolibrary.org/obo/APO_0000152> <https://w3id.org/biolink/vocab/category> <https://w3id.org/biolink/vocab/NamedThing> .\n"),
            "category triple mismatch.\nGot:\n{output}"
        );

        assert!(
            output.contains("provided_by> \"phenio_nodes\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "provided_by should have ^^<xsd:string> type.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_node_with_label_and_description() {
        let mut schema = test_util::get_test_schema();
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

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);

        assert!(
            output.contains("<http://www.w3.org/2000/01/rdf-schema#label> \"anterior-posterior axis\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "rdfs:label should have xsd:string.\nGot:\n{output}"
        );
        assert!(
            output.contains("<http://purl.org/dc/terms/description> \"An axis that extends through an organism from head end to opposite end of body or tail.\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "dcterms:description should have xsd:string.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_literal_escaping() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![Some("Line1\nLine2")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);
        assert!(
            output.contains("Line1\\nLine2"),
            "Newline not escaped.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_unknown_columns_produce_unknown_namespace() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("APO:0000152")])),
            ("file_source", string_col(vec![Some("phenio_nodes")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);

        assert!(
            output.contains("<https://www.example.org/UNKNOWN/file_source> \"phenio_nodes\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "file_source should map to UNKNOWN namespace.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_null_values_skipped() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![None])),
            ("category", string_col(vec![None])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);
        assert!(output.is_empty(), "No triples expected for null values.\nGot:\n{output}");
    }

    #[test]
    fn test_multiple_nodes_in_batch() {
        let mut schema = test_util::get_test_schema();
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

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);

        assert!(output.contains("MONDO_0000001"), "MONDO node missing");
        assert!(output.contains("HP_0000001"), "HP node missing");
        assert!(output.contains("\"disease or disorder\""), "MONDO label missing");
        assert!(output.contains("\"All\""), "HP label missing");
    }

    // -----------------------------------------------------------------------
    // Triple count test (equivalent to kgx test_write_rdf1 line-counting)
    // -----------------------------------------------------------------------

    #[test]
    fn test_node_triple_count() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![Some("disease")])),
            ("category", string_col(vec![Some("biolink:Disease")])),
            ("provided_by", string_col(vec![Some("mondo_nodes")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);
        let count = output.lines().count();
        assert_eq!(count, 3, "Expected 3 triples (name, category, provided_by).\nGot:\n{output}");
    }

    // -----------------------------------------------------------------------
    // URI array property on nodes (e.g., category is multivalued)
    // -----------------------------------------------------------------------

    #[test]
    fn test_node_uri_array_property() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("category", string_list_col(vec![Some(vec!["biolink:Disease", "biolink:NamedThing"])])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);
        assert!(
            output.contains("<https://w3id.org/biolink/vocab/Disease>"),
            "First category URI missing.\nGot:\n{output}"
        );
        assert!(
            output.contains("<https://w3id.org/biolink/vocab/NamedThing>"),
            "Second category URI missing.\nGot:\n{output}"
        );
        assert_eq!(output.lines().count(), 2, "Expected 2 category triples.\nGot:\n{output}");
    }

    // -----------------------------------------------------------------------
    // Tabs and quotes in literals (matching kgx _prepare_object escaping)
    // -----------------------------------------------------------------------

    #[test]
    fn test_literal_escaping_tabs_and_quotes() {
        let mut schema = test_util::get_test_schema();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("MONDO:0000001")])),
            ("name", string_col(vec![Some("has\t\"special\" chars\\here")])),
        ]);

        let output = serialize_nodes(&batch, &monarch_expander(), &mut schema);
        assert!(output.contains(r#"has\t\"special\" chars\\here"#),
            "Tabs, quotes, and backslashes should be escaped.\nGot:\n{output}");
    }
}
