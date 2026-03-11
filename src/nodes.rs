use crate::arrow_reader::{get_column_names, get_string_array_value, get_string_value};
use crate::config::PropertyType;
use crate::curie::CurieExpander;
use crate::ntriples::{
    write_plain_literal_triple, write_typed_literal_triple, write_uri_triple, XSD_BOOLEAN,
    XSD_DOUBLE, XSD_INTEGER, XSD_STRING,
};
use crate::schema::{BiolinkSchema, PredicateMap};
use arrow::record_batch::RecordBatch;
use flate2::write::GzEncoder;
use flate2::Compression;
use rayon::prelude::*;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

pub fn convert_batches_to_ntriples(
    batches: impl Iterator<Item = RecordBatch>,
    expander: &CurieExpander,
    schema: &mut BiolinkSchema,
    output_path: &Path,
) -> Result<u64, crate::error::Error> {
    let is_gz = output_path.extension().map_or(false, |e| e == "gz");
    let file = File::create(output_path)?;
    let mut writer = BufWriter::with_capacity(4 * 1024 * 1024, file);

    // Collect all batches so we can process them in parallel
    let all_batches: Vec<RecordBatch> = batches.collect();

    let num_threads = rayon::current_num_threads();

    // Union all column names across batches and pre-resolve predicates
    let mut all_columns = HashSet::new();
    for batch in &all_batches {
        for name in get_column_names(batch) {
            all_columns.insert(name);
        }
    }
    let columns_vec: Vec<String> = all_columns.into_iter().collect();
    let pred_map = schema.resolve_columns(&columns_vec);

    let triple_count;

    if is_gz {
        // For .gz: process in chunks, gzip-compress per-batch in parallel.
        // Each batch becomes an independent gzip member (standard multi-member gzip).
        let mut count = 0u64;
        let chunk_size = num_threads;

        for chunk in all_batches.chunks(chunk_size) {
            let results: Result<Vec<(Vec<u8>, u64)>, crate::error::Error> = chunk
                .par_iter()
                .map(|batch| {
                    let mut buf = Vec::new();
                    let c = process_batch_with_map(batch, expander, &pred_map, &mut buf)?;
                    let mut compressed = Vec::new();
                    let mut enc = GzEncoder::new(&mut compressed, Compression::default());
                    enc.write_all(&buf)?;
                    enc.finish()?;
                    Ok((compressed, c))
                })
                .collect();

            for (buf, c) in results? {
                writer.write_all(&buf)?;
                count += c;
            }
        }

        writer.flush()?;
        triple_count = count;
    } else {
        // For uncompressed: each rayon thread processes a batch then writes
        // through a Mutex, overlapping processing with I/O across threads.
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Mutex;

        let writer = Mutex::new(writer);
        let atomic_count = AtomicU64::new(0);

        all_batches
            .par_iter()
            .try_for_each(|batch| -> Result<(), crate::error::Error> {
                let mut buf = Vec::new();
                let count = process_batch_with_map(batch, expander, &pred_map, &mut buf)?;
                writer.lock().unwrap().write_all(&buf)?;
                atomic_count.fetch_add(count, Ordering::Relaxed);
                Ok(())
            })?;

        let mut writer = writer.into_inner().unwrap();
        writer.flush()?;
        triple_count = atomic_count.load(Ordering::Relaxed);
    }

    Ok(triple_count)
}

fn process_batch(
    batch: &RecordBatch,
    expander: &CurieExpander,
    schema: &mut BiolinkSchema,
    writer: &mut impl Write,
) -> Result<u64, crate::error::Error> {
    let columns = get_column_names(batch);
    let pred_map = schema.resolve_columns(&columns);
    process_batch_with_map(batch, expander, &pred_map, writer)
}

pub(crate) fn process_batch_with_map(
    batch: &RecordBatch,
    expander: &CurieExpander,
    pred_map: &PredicateMap,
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

            if let Some((predicate_str, prop_type)) = pred_map.get(column.as_str()) {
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
    // process_batch_with_map vs process_batch equivalence
    // -----------------------------------------------------------------------

    #[test]
    fn test_process_batch_with_map_matches_original() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();
        let batch = make_node_batch(vec![
            ("id", string_col(vec![Some("APO:0000152"), Some("MONDO:0000001")])),
            ("name", string_col(vec![Some("some name"), Some("disease")])),
            ("category", string_col(vec![Some("biolink:NamedThing"), Some("biolink:Disease")])),
            ("provided_by", string_col(vec![Some("phenio_nodes"), Some("mondo_nodes")])),
        ]);

        // Via process_batch (uses schema internally)
        let mut buf_original = Vec::new();
        process_batch(&batch, &expander, &mut schema, &mut buf_original).unwrap();

        // Via process_batch_with_map (pre-resolved)
        let columns = crate::arrow_reader::get_column_names(&batch);
        let pred_map = schema.resolve_columns(&columns);
        let mut buf_map = Vec::new();
        process_batch_with_map(&batch, &expander, &pred_map, &mut buf_map).unwrap();

        assert_eq!(
            String::from_utf8(buf_original).unwrap(),
            String::from_utf8(buf_map).unwrap(),
            "process_batch_with_map should produce identical output"
        );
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
    // Parallel multi-batch tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_parallel_multi_batch_matches_sequential_content() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();

        let batches: Vec<RecordBatch> = (0..4)
            .map(|i| {
                make_node_batch(vec![
                    ("id", string_col(vec![Some(&format!("MONDO:000000{i}"))])),
                    ("name", string_col(vec![Some(&format!("disease_{i}"))])),
                    ("category", string_col(vec![Some("biolink:Disease")])),
                ])
            })
            .collect();

        // Parallel via convert_batches_to_ntriples
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("nodes.nt");
        let count = convert_batches_to_ntriples(
            batches.clone().into_iter(),
            &expander,
            &mut schema,
            &out,
        )
        .unwrap();

        let output = std::fs::read_to_string(&out).unwrap();
        let mut parallel_lines: Vec<&str> = output.lines().collect();
        parallel_lines.sort();

        // Sequential via process_batch
        let mut seq_buf = Vec::new();
        let columns: Vec<String> = vec!["id", "name", "category"].iter().map(|s| s.to_string()).collect();
        let pred_map = schema.resolve_columns(&columns);
        for batch in &batches {
            process_batch_with_map(batch, &expander, &pred_map, &mut seq_buf).unwrap();
        }
        let seq_output = String::from_utf8(seq_buf).unwrap();
        let mut seq_lines: Vec<&str> = seq_output.lines().collect();
        seq_lines.sort();

        assert_eq!(parallel_lines, seq_lines, "Sorted lines should match");
        assert_eq!(count, 8, "4 batches × 2 triples each = 8");
    }

    #[test]
    fn test_multi_batch_triple_count_stable() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();

        let batches: Vec<RecordBatch> = (0..10)
            .map(|i| {
                make_node_batch(vec![
                    ("id", string_col(vec![Some(&format!("MONDO:00000{:02}", i))])),
                    ("name", string_col(vec![Some(&format!("disease_{i}"))])),
                ])
            })
            .collect();

        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("nodes.nt");
        let count = convert_batches_to_ntriples(
            batches.into_iter(),
            &expander,
            &mut schema,
            &out,
        )
        .unwrap();

        assert_eq!(count, 10, "10 batches × 1 triple each = 10");

        let output = std::fs::read_to_string(&out).unwrap();
        assert_eq!(output.lines().count(), 10);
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
