use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Schema error: {0}")]
    Schema(String),

    #[error("Missing required column: {0}")]
    MissingColumn(String),

    #[error("Invalid CURIE: {0}")]
    InvalidCurie(String),

    #[error("Configuration error: {0}")]
    Config(String),
}
