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
