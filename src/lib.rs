use pyo3::prelude::*;

pub mod arrow_reader;
pub mod config;
pub mod curie;
pub mod edges;
pub mod error;
pub mod nodes;
pub mod ntriples;
pub mod schema;
#[cfg(test)]
pub(crate) mod test_util;

use arrow::pyarrow::PyArrowType;
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::path::PathBuf;

/// Convert DuckDB nodes table (as Arrow) to N-Triples
#[pyfunction]
#[pyo3(signature = (batches, prefix_map, output_path, schema_path))]
fn nodes_to_ntriples(
    py: Python<'_>,
    batches: Vec<PyArrowType<RecordBatch>>,
    prefix_map: HashMap<String, String>,
    output_path: PathBuf,
    schema_path: PathBuf,
) -> PyResult<u64> {
    let mut biolink_schema = schema::BiolinkSchema::from_yaml(&schema_path)
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
    let expander = curie::CurieExpander::new(prefix_map);

    // Release the GIL so rayon threads can run freely
    py.allow_threads(|| {
        nodes::convert_batches_to_ntriples(
            batches.into_iter().map(|b| b.0),
            &expander,
            &mut biolink_schema,
            &output_path,
        )
    })
    .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))
}

/// Convert DuckDB edges table (as Arrow) to N-Triples with reification
#[pyfunction]
#[pyo3(signature = (batches, prefix_map, output_path, schema_path, reify=true))]
fn edges_to_ntriples(
    py: Python<'_>,
    batches: Vec<PyArrowType<RecordBatch>>,
    prefix_map: HashMap<String, String>,
    output_path: PathBuf,
    schema_path: PathBuf,
    reify: bool,
) -> PyResult<u64> {
    let mut biolink_schema = schema::BiolinkSchema::from_yaml(&schema_path)
        .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))?;
    let expander = curie::CurieExpander::new(prefix_map);

    // Release the GIL so rayon threads can run freely
    py.allow_threads(|| {
        edges::convert_batches_to_ntriples(
            batches.into_iter().map(|b| b.0),
            &expander,
            &mut biolink_schema,
            &output_path,
            reify,
        )
    })
    .map_err(|e| PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(e.to_string()))
}

#[pymodule]
fn kgx2rdf(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(nodes_to_ntriples, m)?)?;
    m.add_function(wrap_pyfunction!(edges_to_ntriples, m)?)?;
    Ok(())
}
