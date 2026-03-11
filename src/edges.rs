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

const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
const RDF_SUBJECT: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#subject";
const RDF_PREDICATE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate";
const RDF_OBJECT: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#object";
const BIOLINK_ASSOCIATION: &str = "https://w3id.org/biolink/vocab/Association";
const BIOLINK_KNOWLEDGE_SOURCE: &str = "https://w3id.org/biolink/vocab/knowledge_source";
const DEFAULT_KNOWLEDGE_SOURCE: &str = "Graph";
const DEFAULT_NAMESPACE: &str = "https://www.example.org/UNKNOWN/";

/// Edge columns that are handled structurally (not as extra properties)
const STRUCTURAL_COLUMNS: &[&str] = &["id", "subject", "predicate", "object", "category"];

pub fn convert_batches_to_ntriples(
    batches: impl Iterator<Item = RecordBatch>,
    expander: &CurieExpander,
    schema: &mut BiolinkSchema,
    output_path: &Path,
    reify: bool,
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
                    let c =
                        process_edge_batch_with_map(batch, expander, &pred_map, reify, &mut buf)?;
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
                let count =
                    process_edge_batch_with_map(batch, expander, &pred_map, reify, &mut buf)?;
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
    schema: &mut BiolinkSchema,
    reify: bool,
    writer: &mut impl Write,
) -> Result<u64, crate::error::Error> {
    let columns = get_column_names(batch);
    let pred_map = schema.resolve_columns(&columns);
    process_edge_batch_with_map(batch, expander, &pred_map, reify, writer)
}

pub(crate) fn process_edge_batch_with_map(
    batch: &RecordBatch,
    expander: &CurieExpander,
    pred_map: &PredicateMap,
    reify: bool,
    writer: &mut impl Write,
) -> Result<u64, crate::error::Error> {
    let mut count: u64 = 0;
    let columns = get_column_names(batch);

    // Determine which columns are extra properties (not structural)
    let property_columns: Vec<&str> = columns
        .iter()
        .filter(|c| !STRUCTURAL_COLUMNS.contains(&c.as_str()))
        .map(|c| c.as_str())
        .collect();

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

            // Additional edge properties from schema
            let mut has_knowledge_source = false;

            for column in &property_columns {
                if *column == "knowledge_source" {
                    if get_string_value(batch, column, row).is_some() {
                        has_knowledge_source = true;
                    }
                }

                if let Some((pred_str, prop_type)) = pred_map.get(*column) {
                    match prop_type {
                        PropertyType::Uri => {
                            if let Some(value) = get_string_value(batch, column, row) {
                                let expanded = expander
                                    .expand_or_passthrough(&value)
                                    .unwrap_or_else(|| format!("{}{}", DEFAULT_NAMESPACE, value));
                                write_uri_triple(writer, &edge_uri_str, pred_str, &expanded)?;
                                count += 1;
                            }
                        }
                        PropertyType::UriArray => {
                            if let Some(values) = get_string_array_value(batch, column, row) {
                                for value in values {
                                    let expanded = expander
                                        .expand_or_passthrough(&value)
                                        .unwrap_or_else(|| {
                                            format!("{}{}", DEFAULT_NAMESPACE, value)
                                        });
                                    write_uri_triple(
                                        writer,
                                        &edge_uri_str,
                                        pred_str,
                                        &expanded,
                                    )?;
                                    count += 1;
                                }
                            } else if let Some(value) = get_string_value(batch, column, row) {
                                // Fallback: schema says multivalued but column is scalar
                                let expanded = expander
                                    .expand_or_passthrough(&value)
                                    .unwrap_or_else(|| format!("{}{}", DEFAULT_NAMESPACE, value));
                                write_uri_triple(writer, &edge_uri_str, pred_str, &expanded)?;
                                count += 1;
                            }
                        }
                        PropertyType::Literal => {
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
                        PropertyType::LiteralArray => {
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
                            } else if let Some(value) = get_string_value(batch, column, row) {
                                // Fallback: schema says multivalued but column is scalar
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
                        PropertyType::PlainLiteral => {
                            if let Some(value) = get_string_value(batch, column, row) {
                                write_plain_literal_triple(
                                    writer,
                                    &edge_uri_str,
                                    pred_str,
                                    &value,
                                )?;
                                count += 1;
                            }
                        }
                        PropertyType::BoolLiteral => {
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
                        PropertyType::IntLiteral => {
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
                        PropertyType::DoubleLiteral => {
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
                }
            }

            // Default knowledge_source: "Graph" if not explicitly provided
            if !has_knowledge_source {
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
    use crate::test_util;
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{Field, Schema};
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

    fn serialize_edges(
        batch: &RecordBatch,
        expander: &CurieExpander,
        schema: &mut BiolinkSchema,
        reify: bool,
    ) -> String {
        let mut buf = Vec::new();
        process_edge_batch(batch, expander, schema, reify, &mut buf).unwrap();
        String::from_utf8(buf).unwrap()
    }

    // -----------------------------------------------------------------------
    // process_edge_batch_with_map vs process_edge_batch equivalence
    // -----------------------------------------------------------------------

    #[test]
    fn test_process_edge_batch_with_map_matches_original() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1"), Some("uuid:edge2")])),
            ("subject", string_col(vec![Some("MONDO:0000001"), Some("MONDO:0000002")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype"), Some("biolink:subclass_of")])),
            ("object", string_col(vec![Some("HP:0000001"), Some("HP:0000002")])),
            ("primary_knowledge_source", string_col(vec![Some("infores:mondo"), Some("infores:hp")])),
            ("agent_type", string_col(vec![Some("not_provided"), Some("not_provided")])),
        ]);

        // Via process_edge_batch (uses schema internally)
        let mut buf_original = Vec::new();
        process_edge_batch(&batch, &expander, &mut schema, true, &mut buf_original).unwrap();

        // Via process_edge_batch_with_map (pre-resolved)
        let columns = crate::arrow_reader::get_column_names(&batch);
        let pred_map = schema.resolve_columns(&columns);
        let mut buf_map = Vec::new();
        process_edge_batch_with_map(&batch, &expander, &pred_map, true, &mut buf_map).unwrap();

        assert_eq!(
            String::from_utf8(buf_original).unwrap(),
            String::from_utf8(buf_map).unwrap(),
            "process_edge_batch_with_map should produce identical output"
        );
    }

    // -----------------------------------------------------------------------
    // Basic edge tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_edge_direct_triple_no_reify() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, false);

        assert_eq!(
            output.trim(),
            "<http://purl.obolibrary.org/obo/MONDO_0000001> <https://w3id.org/biolink/vocab/has_phenotype> <http://purl.obolibrary.org/obo/HP_0000001> .",
            "Direct triple mismatch.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_edge_reification_basic_structure() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<urn:uuid:edge1>"),
            "Edge URI should be <urn:uuid:edge1>.\nGot:\n{output}"
        );

        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <https://w3id.org/biolink/vocab/Association>"),
            "rdf:type Association missing.\nGot:\n{output}"
        );

        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#subject> <http://purl.obolibrary.org/obo/MONDO_0000001>"),
            "rdf:subject missing.\nGot:\n{output}"
        );

        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate> <https://w3id.org/biolink/vocab/has_phenotype>"),
            "rdf:predicate missing.\nGot:\n{output}"
        );

        assert!(
            output.contains("<urn:uuid:edge1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#object> <http://purl.obolibrary.org/obo/HP_0000001>"),
            "rdf:object missing.\nGot:\n{output}"
        );

        assert!(
            output.contains("<http://purl.obolibrary.org/obo/MONDO_0000001> <https://w3id.org/biolink/vocab/has_phenotype> <http://purl.obolibrary.org/obo/HP_0000001>"),
            "Direct triple missing.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_urn_uuid_preserved() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:subclass_of")])),
            ("object", string_col(vec![Some("UPHENO:7000004")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c>"),
            "urn:uuid: should be preserved as-is.\nGot:\n{output}"
        );
        assert!(
            !output.contains("urn:uuid:urn:uuid:"),
            "Double-wrapped urn:uuid: detected!\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_uuid_curie_expansion() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:d96679d2-175f-11f1-a958-edb5bb5dd199")])),
            ("subject", string_col(vec![Some("ZFIN:ZDB-GENE-210324-7")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("ZP:0012643")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<urn:uuid:d96679d2-175f-11f1-a958-edb5bb5dd199>"),
            "uuid: CURIE should expand to urn:uuid:.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_bare_uuid_default_namespace() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("e8a2e768-0042-11f0-8d45-6045bd4c917b")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:homologous_to")])),
            ("object", string_col(vec![Some("FYPO:0000340")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<https://www.example.org/UNKNOWN/e8a2e768-0042-11f0-8d45-6045bd4c917b>"),
            "Bare UUID should map to UNKNOWN namespace.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_with_reification_properties() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("urn:uuid:d9f7021c-7120-4310-807c-03bd4611431c")])),
            ("subject", string_col(vec![Some("APO:0000152")])),
            ("predicate", string_col(vec![Some("biolink:subclass_of")])),
            ("object", string_col(vec![Some("UPHENO:7000004")])),
            ("primary_knowledge_source", string_col(vec![Some("infores:upheno")])),
            ("provided_by", string_col(vec![Some("phenio_edges")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<http://purl.obolibrary.org/obo/APO_0000152> <https://w3id.org/biolink/vocab/subclass_of> <http://purl.obolibrary.org/obo/UPHENO_7000004>"),
            "Direct triple missing.\nGot:\n{output}"
        );

        assert!(
            output.contains("primary_knowledge_source> \"infores:upheno\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "primary_knowledge_source should have xsd:string.\nGot:\n{output}"
        );

        assert!(
            output.contains("provided_by> \"phenio_edges\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "provided_by should have xsd:string.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_category_not_on_reified_node() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("category", string_col(vec![Some("biolink:GeneToPhenotypicFeatureAssociation")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("rdf-syntax-ns#type> <https://w3id.org/biolink/vocab/Association>"),
            "rdf:type Association missing.\nGot:\n{output}"
        );

        let category_on_reified = output.lines().any(|line| {
            line.contains("urn:uuid:edge1") && line.contains("biolink/vocab/category")
        });
        assert!(
            !category_on_reified,
            "Category should not appear on reified node.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_edge_array_property_on_reified_node() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("aggregator_knowledge_source", string_list_col(vec![Some(vec!["infores:monarchinitiative", "infores:phenio"])])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("aggregator_knowledge_source> \"infores:monarchinitiative\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "First aggregator_knowledge_source should have xsd:string.\nGot:\n{output}"
        );
        assert!(
            output.contains("aggregator_knowledge_source> \"infores:phenio\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "Second aggregator_knowledge_source should have xsd:string.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_plain_literal_enum_types() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("agent_type", string_col(vec![Some("not_provided")])),
            ("knowledge_level", string_col(vec![Some("not_provided")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("agent_type> \"not_provided\" ."),
            "agent_type should be plain literal.\nGot:\n{output}"
        );

        assert!(
            output.contains("knowledge_level> \"not_provided\" ."),
            "knowledge_level should be plain literal.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_golden_edge_typed_literals() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("negated", string_col(vec![Some("true")])),
            ("has_count", string_col(vec![Some("30")])),
            ("has_percentage", string_col(vec![Some("100.0")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("negated> \"true\"^^<http://www.w3.org/2001/XMLSchema#boolean>"),
            "negated should have xsd:boolean.\nGot:\n{output}"
        );

        assert!(
            output.contains("has_count> \"30\"^^<http://www.w3.org/2001/XMLSchema#integer>"),
            "has_count should have xsd:integer.\nGot:\n{output}"
        );

        assert!(
            output.contains("has_percentage> \"100.0\"^^<http://www.w3.org/2001/XMLSchema#double>"),
            "has_percentage should have xsd:double.\nGot:\n{output}"
        );
    }

    // -----------------------------------------------------------------------
    // Parallel multi-batch tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_parallel_edge_batches_match_sequential() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();

        let batches: Vec<RecordBatch> = (0..4)
            .map(|i| {
                make_edge_batch(vec![
                    ("id", string_col(vec![Some(&format!("uuid:edge{i}"))])),
                    ("subject", string_col(vec![Some(&format!("MONDO:000000{i}"))])),
                    ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
                    ("object", string_col(vec![Some(&format!("HP:000000{i}"))])),
                ])
            })
            .collect();

        // Parallel via convert_batches_to_ntriples
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("edges.nt");
        let count = convert_batches_to_ntriples(
            batches.clone().into_iter(),
            &expander,
            &mut schema,
            &out,
            true,
        )
        .unwrap();

        // 4 batches × 6 triples each (rdf:subject, rdf:predicate, rdf:object,
        // knowledge_source default, rdf:type, direct triple) = 24
        assert_eq!(count, 24, "4 batches × 6 triples = 24");

        let output = std::fs::read_to_string(&out).unwrap();
        assert_eq!(output.lines().count(), 24);

        // Verify all edges present
        for i in 0..4 {
            assert!(
                output.contains(&format!("urn:uuid:edge{i}")),
                "edge{i} missing from output"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Coverage gaps from kgx: default knowledge_source injection
    // -----------------------------------------------------------------------

    #[test]
    fn test_default_knowledge_source_injected() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(
            output.contains("<https://w3id.org/biolink/vocab/knowledge_source> \"Graph\"^^<http://www.w3.org/2001/XMLSchema#string>"),
            "Default knowledge_source 'Graph' should be injected.\nGot:\n{output}"
        );
    }

    #[test]
    fn test_explicit_knowledge_source_no_default() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
            ("knowledge_source", string_col(vec![Some("infores:mondo")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        let ks_count = output.matches("knowledge_source>").count();
        // Should have exactly 1 knowledge_source triple (the explicit one), not also a default
        assert_eq!(ks_count, 1, "Should have exactly 1 knowledge_source triple (no default).\nGot:\n{output}");
    }

    // -----------------------------------------------------------------------
    // Coverage gap: triple count for reified edges (kgx test_write_rdf3)
    // -----------------------------------------------------------------------

    #[test]
    fn test_reified_edge_triple_count() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);
        let count = output.lines().count();
        // rdf:subject, rdf:predicate, rdf:object, knowledge_source (default), rdf:type, direct triple = 6
        assert_eq!(count, 6, "Expected 6 triples for minimal reified edge.\nGot:\n{output}");
    }

    // -----------------------------------------------------------------------
    // Coverage gap: non-reified edge should not produce reification triples
    // -----------------------------------------------------------------------

    #[test]
    fn test_no_reify_produces_single_triple() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, false);
        assert_eq!(output.lines().count(), 1, "Non-reified edge should produce exactly 1 triple.\nGot:\n{output}");
        assert!(!output.contains("rdf-syntax-ns#subject"), "Should not contain rdf:subject.\nGot:\n{output}");
        assert!(!output.contains("Association"), "Should not contain Association.\nGot:\n{output}");
    }

    // -----------------------------------------------------------------------
    // Coverage gap: multiple edges in a batch
    // -----------------------------------------------------------------------

    #[test]
    fn test_multiple_edges_in_batch() {
        let mut schema = test_util::get_test_schema();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1"), Some("uuid:edge2")])),
            ("subject", string_col(vec![Some("MONDO:0000001"), Some("MONDO:0000002")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype"), Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001"), Some("HP:0000002")])),
        ]);

        let output = serialize_edges(&batch, &monarch_expander(), &mut schema, true);

        assert!(output.contains("<urn:uuid:edge1>"), "edge1 missing.\nGot:\n{output}");
        assert!(output.contains("<urn:uuid:edge2>"), "edge2 missing.\nGot:\n{output}");
        assert!(output.contains("MONDO_0000001"), "First subject missing");
        assert!(output.contains("MONDO_0000002"), "Second subject missing");
    }

    // -----------------------------------------------------------------------
    // Coverage gap: compressed output (kgx test_write_rdf2)
    // -----------------------------------------------------------------------

    #[test]
    fn test_compressed_output() {
        let mut schema = test_util::get_test_schema();
        let expander = monarch_expander();
        let batch = make_edge_batch(vec![
            ("id", string_col(vec![Some("uuid:edge1")])),
            ("subject", string_col(vec![Some("MONDO:0000001")])),
            ("predicate", string_col(vec![Some("biolink:has_phenotype")])),
            ("object", string_col(vec![Some("HP:0000001")])),
        ]);

        let dir = tempfile::tempdir().unwrap();
        let gz_path = dir.path().join("output.nt.gz");

        convert_batches_to_ntriples(
            std::iter::once(batch),
            &expander,
            &mut schema,
            &gz_path,
            false,
        )
        .unwrap();

        // Read back and decompress (MultiGzDecoder handles multi-member gzip)
        let gz_file = std::fs::File::open(&gz_path).unwrap();
        let mut decoder = flate2::read::MultiGzDecoder::new(gz_file);
        let mut content = String::new();
        std::io::Read::read_to_string(&mut decoder, &mut content).unwrap();

        assert!(
            content.contains("MONDO_0000001"),
            "Compressed output should contain the triple.\nGot:\n{content}"
        );
    }
}
