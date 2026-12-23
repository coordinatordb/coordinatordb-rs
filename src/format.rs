//! Built-in CoordinatorDB input/output formats synchronized with `spec/formats.json`.

use std::fmt;
use std::str::FromStr;

use crate::error::Error;

/// Header metadata mode emitted/expected by a format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeaderMode {
    /// No header lines (`none`).
    None,
    /// Column names only (`names`).
    Names,
    /// Column names and SQL types (`names_and_types`).
    NamesAndTypes,
}

impl HeaderMode {
    /// Canonical lowercase name matching `spec/formats.json`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Names => "names",
            Self::NamesAndTypes => "names_and_types",
        }
    }
}

/// All 23 built-in CoordinatorDB data formats (`spec/formats.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Format {
    /// `arrow_file`.
    ArrowFile,
    /// `arrow_stream`.
    ArrowStream,
    /// `binary_column_blocks`.
    BinaryColumnBlocks,
    /// `binary_rows`.
    BinaryRows,
    /// `binary_rows_with_column_names`.
    BinaryRowsWithColumnNames,
    /// `binary_rows_with_column_names_and_types`.
    BinaryRowsWithColumnNamesAndTypes,
    /// `chart`.
    Chart,
    /// `csv`.
    Csv,
    /// `csv_with_column_names`.
    CsvWithColumnNames,
    /// `csv_with_column_names_and_types`.
    CsvWithColumnNamesAndTypes,
    /// `json_lines`.
    JsonLines,
    /// `message_pack`.
    MessagePack,
    /// `numpy`.
    Numpy,
    /// `one_field_per_line`.
    OneFieldPerLine,
    /// `parquet`.
    Parquet,
    /// `protobuf`.
    Protobuf,
    /// `regexp`.
    Regexp,
    /// `sql_values`.
    SqlValues,
    /// `table`.
    Table,
    /// `tsv`.
    Tsv,
    /// `tsv_with_column_names`.
    TsvWithColumnNames,
    /// `tsv_with_column_names_and_types`.
    TsvWithColumnNamesAndTypes,
    /// `xlsx`.
    Xlsx,
}

impl Format {
    /// All 23 canonical formats in alphabetical order.
    pub const ALL: &'static [Self] = &[
        Self::ArrowFile,
        Self::ArrowStream,
        Self::BinaryColumnBlocks,
        Self::BinaryRows,
        Self::BinaryRowsWithColumnNames,
        Self::BinaryRowsWithColumnNamesAndTypes,
        Self::Chart,
        Self::Csv,
        Self::CsvWithColumnNames,
        Self::CsvWithColumnNamesAndTypes,
        Self::JsonLines,
        Self::MessagePack,
        Self::Numpy,
        Self::OneFieldPerLine,
        Self::Parquet,
        Self::Protobuf,
        Self::Regexp,
        Self::SqlValues,
        Self::Table,
        Self::Tsv,
        Self::TsvWithColumnNames,
        Self::TsvWithColumnNamesAndTypes,
        Self::Xlsx,
    ];

    /// Canonical lowercase CoordinatorDB format identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ArrowFile => "arrow_file",
            Self::ArrowStream => "arrow_stream",
            Self::BinaryColumnBlocks => "binary_column_blocks",
            Self::BinaryRows => "binary_rows",
            Self::BinaryRowsWithColumnNames => "binary_rows_with_column_names",
            Self::BinaryRowsWithColumnNamesAndTypes => "binary_rows_with_column_names_and_types",
            Self::Chart => "chart",
            Self::Csv => "csv",
            Self::CsvWithColumnNames => "csv_with_column_names",
            Self::CsvWithColumnNamesAndTypes => "csv_with_column_names_and_types",
            Self::JsonLines => "json_lines",
            Self::MessagePack => "message_pack",
            Self::Numpy => "numpy",
            Self::OneFieldPerLine => "one_field_per_line",
            Self::Parquet => "parquet",
            Self::Protobuf => "protobuf",
            Self::Regexp => "regexp",
            Self::SqlValues => "sql_values",
            Self::Table => "table",
            Self::Tsv => "tsv",
            Self::TsvWithColumnNames => "tsv_with_column_names",
            Self::TsvWithColumnNamesAndTypes => "tsv_with_column_names_and_types",
            Self::Xlsx => "xlsx",
        }
    }

    /// Looks up a built-in format by its canonical name (case-insensitive).
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "arrow_file" => Some(Self::ArrowFile),
            "arrow_stream" => Some(Self::ArrowStream),
            "binary_column_blocks" => Some(Self::BinaryColumnBlocks),
            "binary_rows" => Some(Self::BinaryRows),
            "binary_rows_with_column_names" => Some(Self::BinaryRowsWithColumnNames),
            "binary_rows_with_column_names_and_types" => {
                Some(Self::BinaryRowsWithColumnNamesAndTypes)
            }
            "chart" => Some(Self::Chart),
            "csv" => Some(Self::Csv),
            "csv_with_column_names" => Some(Self::CsvWithColumnNames),
            "csv_with_column_names_and_types" => Some(Self::CsvWithColumnNamesAndTypes),
            "json_lines" => Some(Self::JsonLines),
            "message_pack" => Some(Self::MessagePack),
            "numpy" => Some(Self::Numpy),
            "one_field_per_line" => Some(Self::OneFieldPerLine),
            "parquet" => Some(Self::Parquet),
            "protobuf" => Some(Self::Protobuf),
            "regexp" => Some(Self::Regexp),
            "sql_values" => Some(Self::SqlValues),
            "table" => Some(Self::Table),
            "tsv" => Some(Self::Tsv),
            "tsv_with_column_names" => Some(Self::TsvWithColumnNames),
            "tsv_with_column_names_and_types" => Some(Self::TsvWithColumnNamesAndTypes),
            "xlsx" => Some(Self::Xlsx),
            _ => None,
        }
    }

    /// Returns `true` if this format can be used for `INSERT ... FORMAT <fmt>`.
    pub const fn is_input(self) -> bool {
        match self {
            Self::ArrowFile => true,
            Self::ArrowStream => true,
            Self::BinaryColumnBlocks => true,
            Self::BinaryRows => true,
            Self::BinaryRowsWithColumnNames => true,
            Self::BinaryRowsWithColumnNamesAndTypes => true,
            Self::Chart => false,
            Self::Csv => true,
            Self::CsvWithColumnNames => true,
            Self::CsvWithColumnNamesAndTypes => true,
            Self::JsonLines => true,
            Self::MessagePack => true,
            Self::Numpy => true,
            Self::OneFieldPerLine => false,
            Self::Parquet => true,
            Self::Protobuf => true,
            Self::Regexp => true,
            Self::SqlValues => true,
            Self::Table => false,
            Self::Tsv => true,
            Self::TsvWithColumnNames => true,
            Self::TsvWithColumnNamesAndTypes => true,
            Self::Xlsx => true,
        }
    }

    /// Returns `true` if this format can be used for query/export output.
    pub const fn is_output(self) -> bool {
        match self {
            Self::ArrowFile => true,
            Self::ArrowStream => true,
            Self::BinaryColumnBlocks => true,
            Self::BinaryRows => false,
            Self::BinaryRowsWithColumnNames => true,
            Self::BinaryRowsWithColumnNamesAndTypes => true,
            Self::Chart => true,
            Self::Csv => true,
            Self::CsvWithColumnNames => true,
            Self::CsvWithColumnNamesAndTypes => true,
            Self::JsonLines => true,
            Self::MessagePack => true,
            Self::Numpy => true,
            Self::OneFieldPerLine => true,
            Self::Parquet => true,
            Self::Protobuf => true,
            Self::Regexp => false,
            Self::SqlValues => false,
            Self::Table => true,
            Self::Tsv => true,
            Self::TsvWithColumnNames => true,
            Self::TsvWithColumnNamesAndTypes => true,
            Self::Xlsx => true,
        }
    }

    /// HTTP `Content-Type` header emitted by CoordinatorDB for output responses (empty for input-only formats).
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::ArrowFile => "application/vnd.apache.arrow.file",
            Self::ArrowStream => "application/vnd.apache.arrow.stream",
            Self::BinaryColumnBlocks => "application/octet-stream",
            Self::BinaryRows => "",
            Self::BinaryRowsWithColumnNames => "application/octet-stream",
            Self::BinaryRowsWithColumnNamesAndTypes => "application/octet-stream",
            Self::Chart => "image/svg+xml; charset=UTF-8",
            Self::Csv => "text/csv; charset=UTF-8; header=absent",
            Self::CsvWithColumnNames => "text/csv; charset=UTF-8; header=present",
            Self::CsvWithColumnNamesAndTypes => "text/csv; charset=UTF-8; header=present",
            Self::JsonLines => "application/x-ndjson; charset=UTF-8",
            Self::MessagePack => "application/octet-stream",
            Self::Numpy => "application/octet-stream",
            Self::OneFieldPerLine => "text/plain; charset=UTF-8",
            Self::Parquet => "application/vnd.apache.parquet",
            Self::Protobuf => "application/octet-stream",
            Self::Regexp => "",
            Self::SqlValues => "",
            Self::Table => "text/plain; charset=UTF-8",
            Self::Tsv => "text/tab-separated-values; charset=UTF-8",
            Self::TsvWithColumnNames => "text/tab-separated-values; charset=UTF-8; header=present",
            Self::TsvWithColumnNamesAndTypes => {
                "text/tab-separated-values; charset=UTF-8; header=present"
            }
            Self::Xlsx => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        }
    }

    /// Header mode (`none`, `names`, or `names_and_types`).
    pub const fn header_mode(self) -> HeaderMode {
        match self {
            Self::ArrowFile => HeaderMode::None,
            Self::ArrowStream => HeaderMode::None,
            Self::BinaryColumnBlocks => HeaderMode::None,
            Self::BinaryRows => HeaderMode::None,
            Self::BinaryRowsWithColumnNames => HeaderMode::Names,
            Self::BinaryRowsWithColumnNamesAndTypes => HeaderMode::NamesAndTypes,
            Self::Chart => HeaderMode::None,
            Self::Csv => HeaderMode::None,
            Self::CsvWithColumnNames => HeaderMode::Names,
            Self::CsvWithColumnNamesAndTypes => HeaderMode::NamesAndTypes,
            Self::JsonLines => HeaderMode::None,
            Self::MessagePack => HeaderMode::None,
            Self::Numpy => HeaderMode::None,
            Self::OneFieldPerLine => HeaderMode::None,
            Self::Parquet => HeaderMode::None,
            Self::Protobuf => HeaderMode::None,
            Self::Regexp => HeaderMode::None,
            Self::SqlValues => HeaderMode::None,
            Self::Table => HeaderMode::None,
            Self::Tsv => HeaderMode::None,
            Self::TsvWithColumnNames => HeaderMode::Names,
            Self::TsvWithColumnNamesAndTypes => HeaderMode::NamesAndTypes,
            Self::Xlsx => HeaderMode::None,
        }
    }

    /// Returns `true` if this format emits/expects header lines.
    pub const fn has_header(self) -> bool {
        match self {
            Self::ArrowFile => false,
            Self::ArrowStream => false,
            Self::BinaryColumnBlocks => false,
            Self::BinaryRows => false,
            Self::BinaryRowsWithColumnNames => true,
            Self::BinaryRowsWithColumnNamesAndTypes => true,
            Self::Chart => false,
            Self::Csv => false,
            Self::CsvWithColumnNames => true,
            Self::CsvWithColumnNamesAndTypes => true,
            Self::JsonLines => false,
            Self::MessagePack => false,
            Self::Numpy => false,
            Self::OneFieldPerLine => false,
            Self::Parquet => false,
            Self::Protobuf => false,
            Self::Regexp => false,
            Self::SqlValues => false,
            Self::Table => false,
            Self::Tsv => false,
            Self::TsvWithColumnNames => true,
            Self::TsvWithColumnNamesAndTypes => true,
            Self::Xlsx => false,
        }
    }

    /// Returns `true` if the format supports random access (e.g. Parquet, Arrow File, XLSX).
    pub const fn supports_random_access(self) -> bool {
        match self {
            Self::ArrowFile => true,
            Self::ArrowStream => false,
            Self::BinaryColumnBlocks => false,
            Self::BinaryRows => false,
            Self::BinaryRowsWithColumnNames => false,
            Self::BinaryRowsWithColumnNamesAndTypes => false,
            Self::Chart => false,
            Self::Csv => false,
            Self::CsvWithColumnNames => false,
            Self::CsvWithColumnNamesAndTypes => false,
            Self::JsonLines => false,
            Self::MessagePack => false,
            Self::Numpy => false,
            Self::OneFieldPerLine => false,
            Self::Parquet => true,
            Self::Protobuf => false,
            Self::Regexp => false,
            Self::SqlValues => false,
            Self::Table => false,
            Self::Tsv => false,
            Self::TsvWithColumnNames => false,
            Self::TsvWithColumnNamesAndTypes => false,
            Self::Xlsx => true,
        }
    }

    /// Returns `true` if the format requires an external schema definition (e.g. Protobuf).
    pub const fn has_external_schema(self) -> bool {
        match self {
            Self::ArrowFile => false,
            Self::ArrowStream => false,
            Self::BinaryColumnBlocks => false,
            Self::BinaryRows => false,
            Self::BinaryRowsWithColumnNames => false,
            Self::BinaryRowsWithColumnNamesAndTypes => false,
            Self::Chart => false,
            Self::Csv => false,
            Self::CsvWithColumnNames => false,
            Self::CsvWithColumnNamesAndTypes => false,
            Self::JsonLines => false,
            Self::MessagePack => false,
            Self::Numpy => false,
            Self::OneFieldPerLine => false,
            Self::Parquet => false,
            Self::Protobuf => true,
            Self::Regexp => false,
            Self::SqlValues => false,
            Self::Table => false,
            Self::Tsv => false,
            Self::TsvWithColumnNames => false,
            Self::TsvWithColumnNamesAndTypes => false,
            Self::Xlsx => false,
        }
    }
}

impl fmt::Display for Format {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Format {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_name(s)
            .ok_or_else(|| Error::InvalidConfig(format!("unknown CoordinatorDB format {s:?}")))
    }
}
