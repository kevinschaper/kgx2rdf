use arrow::array::{Array, ListArray, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

/// Extract string value from a column at given row
pub fn get_string_value(batch: &RecordBatch, column: &str, row: usize) -> Option<String> {
    let col_idx = batch.schema().index_of(column).ok()?;
    let array = batch.column(col_idx);

    if array.is_null(row) {
        return None;
    }

    // Handle different string array types
    match array.data_type() {
        DataType::Utf8 => {
            let string_array = array.as_any().downcast_ref::<StringArray>()?;
            Some(string_array.value(row).to_string())
        }
        DataType::LargeUtf8 => {
            let string_array = array
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()?;
            Some(string_array.value(row).to_string())
        }
        _ => None,
    }
}

/// Extract array of strings from a LIST column at given row
pub fn get_string_array_value(batch: &RecordBatch, column: &str, row: usize) -> Option<Vec<String>> {
    let col_idx = batch.schema().index_of(column).ok()?;
    let array = batch.column(col_idx);

    if array.is_null(row) {
        return None;
    }

    let list_array = array.as_any().downcast_ref::<ListArray>()?;
    let values = list_array.value(row);

    // Handle different inner string types
    let result: Option<Vec<String>> = match values.data_type() {
        DataType::Utf8 => {
            let string_values = values.as_any().downcast_ref::<StringArray>()?;
            let mut result = Vec::with_capacity(string_values.len());
            for i in 0..string_values.len() {
                if !string_values.is_null(i) {
                    result.push(string_values.value(i).to_string());
                }
            }
            Some(result)
        }
        DataType::LargeUtf8 => {
            let string_values = values
                .as_any()
                .downcast_ref::<arrow::array::LargeStringArray>()?;
            let mut result = Vec::with_capacity(string_values.len());
            for i in 0..string_values.len() {
                if !string_values.is_null(i) {
                    result.push(string_values.value(i).to_string());
                }
            }
            Some(result)
        }
        _ => None,
    };

    // Return None if the array is empty
    result.filter(|v| !v.is_empty())
}

/// Get all column names from a batch
pub fn get_column_names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// Check if a column exists in the batch
pub fn has_column(batch: &RecordBatch, column: &str) -> bool {
    batch.schema().index_of(column).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ArrayRef;
    use arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    fn create_test_batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        let id_array: ArrayRef = Arc::new(StringArray::from(vec!["MONDO:0000001", "HGNC:1234"]));
        let name_array: ArrayRef =
            Arc::new(StringArray::from(vec![Some("Test Disease"), None]));

        RecordBatch::try_new(Arc::new(schema), vec![id_array, name_array]).unwrap()
    }

    #[test]
    fn test_get_string_value() {
        let batch = create_test_batch();

        assert_eq!(
            get_string_value(&batch, "id", 0),
            Some("MONDO:0000001".to_string())
        );
        assert_eq!(
            get_string_value(&batch, "name", 0),
            Some("Test Disease".to_string())
        );
        assert_eq!(get_string_value(&batch, "name", 1), None); // null value
        assert_eq!(get_string_value(&batch, "nonexistent", 0), None);
    }

    #[test]
    fn test_get_column_names() {
        let batch = create_test_batch();
        let names = get_column_names(&batch);
        assert_eq!(names, vec!["id".to_string(), "name".to_string()]);
    }

    #[test]
    fn test_has_column() {
        let batch = create_test_batch();
        assert!(has_column(&batch, "id"));
        assert!(has_column(&batch, "name"));
        assert!(!has_column(&batch, "nonexistent"));
    }
}
