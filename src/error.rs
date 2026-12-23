//! Structured CoordinatorDB error types, typed server error classification
//! (`ServerErrorKind`), and all 147 canonical engine error codes synchronized
//! with `spec/error_codes.json` and `spec/conformance.json`.

use std::fmt;
use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Convenient result alias for CoordinatorDB operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Canonical CoordinatorDB numeric error code (`spec/error_codes.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ErrorCode(pub i32);

impl ErrorCode {
    /// Unknown or non-engine error code (`0`).
    pub const UNKNOWN: Self = Self(0);

    /// `SQL_ERROR` (`1000`).
    pub const SQL_ERROR: Self = Self(1000);
    /// `SYNTAX_ERROR` (`1001`).
    pub const SYNTAX_ERROR: Self = Self(1001);
    /// `UNKNOWN_TABLE` (`1002`).
    pub const UNKNOWN_TABLE: Self = Self(1002);
    /// `UNKNOWN_COLUMN` (`1003`).
    pub const UNKNOWN_COLUMN: Self = Self(1003);
    /// `UNKNOWN_DATABASE` (`1004`).
    pub const UNKNOWN_DATABASE: Self = Self(1004);
    /// `UNKNOWN_INDEX` (`1005`).
    pub const UNKNOWN_INDEX: Self = Self(1005);
    /// `UNKNOWN_VIEW` (`1006`).
    pub const UNKNOWN_VIEW: Self = Self(1006);
    /// `UNKNOWN_FUNCTION` (`1008`).
    pub const UNKNOWN_FUNCTION: Self = Self(1008);
    /// `OBJECT_ALREADY_EXISTS` (`1010`).
    pub const OBJECT_ALREADY_EXISTS: Self = Self(1010);
    /// `AMBIGUOUS_COLUMN` (`1011`).
    pub const AMBIGUOUS_COLUMN: Self = Self(1011);
    /// `INVALID_ARGUMENT` (`1012`).
    pub const INVALID_ARGUMENT: Self = Self(1012);
    /// `UNSUPPORTED_FEATURE` (`1013`).
    pub const UNSUPPORTED_FEATURE: Self = Self(1013);
    /// `INVALID_TRANSACTION_STATE` (`1014`).
    pub const INVALID_TRANSACTION_STATE: Self = Self(1014);
    /// `READ_ONLY` (`1017`).
    pub const READ_ONLY: Self = Self(1017);
    /// `TYPE_MISMATCH` (`1018`).
    pub const TYPE_MISMATCH: Self = Self(1018);
    /// `STRING_TOO_LONG` (`1021`).
    pub const STRING_TOO_LONG: Self = Self(1021);
    /// `INCORRECT_DATA` (`1025`).
    pub const INCORRECT_DATA: Self = Self(1025);
    /// `INCOMPLETE_INPUT` (`1026`).
    pub const INCOMPLETE_INPUT: Self = Self(1026);
    /// `COLUMN_COUNT_MISMATCH` (`1027`).
    pub const COLUMN_COUNT_MISMATCH: Self = Self(1027);
    /// `WRONG_ARGUMENT_COUNT` (`1028`).
    pub const WRONG_ARGUMENT_COUNT: Self = Self(1028);
    /// `FUNCTION_MISUSE` (`1029`).
    pub const FUNCTION_MISUSE: Self = Self(1029);
    /// `UNKNOWN_WINDOW` (`1030`).
    pub const UNKNOWN_WINDOW: Self = Self(1030);
    /// `CIRCULAR_REFERENCE` (`1031`).
    pub const CIRCULAR_REFERENCE: Self = Self(1031);
    /// `SQL_LIMIT_EXCEEDED` (`1032`).
    pub const SQL_LIMIT_EXCEEDED: Self = Self(1032);
    /// `INVALID_DEFINITION` (`1033`).
    pub const INVALID_DEFINITION: Self = Self(1033);
    /// `DEPENDENT_OBJECTS_EXIST` (`1035`).
    pub const DEPENDENT_OBJECTS_EXIST: Self = Self(1035);
    /// `DUPLICATE_COLUMN` (`1036`).
    pub const DUPLICATE_COLUMN: Self = Self(1036);
    /// `UNKNOWN_TYPE` (`1037`).
    pub const UNKNOWN_TYPE: Self = Self(1037);
    /// `INVALID_TYPE_DEFINITION` (`1038`).
    pub const INVALID_TYPE_DEFINITION: Self = Self(1038);
    /// `DATA_TYPE_CANNOT_BE_USED_IN_TABLES` (`1039`).
    pub const DATA_TYPE_CANNOT_BE_USED_IN_TABLES: Self = Self(1039);
    /// `ILLEGAL_TYPE_OF_ARGUMENT` (`1040`).
    pub const ILLEGAL_TYPE_OF_ARGUMENT: Self = Self(1040);
    /// `NO_COMMON_TYPE` (`1041`).
    pub const NO_COMMON_TYPE: Self = Self(1041);
    /// `CANNOT_CONVERT_TYPE` (`1042`).
    pub const CANNOT_CONVERT_TYPE: Self = Self(1042);
    /// `CANNOT_PARSE_TEXT` (`1043`).
    pub const CANNOT_PARSE_TEXT: Self = Self(1043);
    /// `UNKNOWN_ELEMENT_OF_ENUM` (`1044`).
    pub const UNKNOWN_ELEMENT_OF_ENUM: Self = Self(1044);
    /// `DECIMAL_OVERFLOW` (`1045`).
    pub const DECIMAL_OVERFLOW: Self = Self(1045);
    /// `TOO_LARGE_STRING_SIZE` (`1046`).
    pub const TOO_LARGE_STRING_SIZE: Self = Self(1046);
    /// `ILLEGAL_DIVISION` (`1047`).
    pub const ILLEGAL_DIVISION: Self = Self(1047);
    /// `UNKNOWN_TIMEZONE` (`1048`).
    pub const UNKNOWN_TIMEZONE: Self = Self(1048);
    /// `SIZES_OF_ARRAYS_DONT_MATCH` (`1049`).
    pub const SIZES_OF_ARRAYS_DONT_MATCH: Self = Self(1049);
    /// `SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY` (`1050`).
    pub const SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY: Self = Self(1050);
    /// `INCORRECT_RESULT_OF_SCALAR_SUBQUERY` (`1051`).
    pub const INCORRECT_RESULT_OF_SCALAR_SUBQUERY: Self = Self(1051);
    /// `CANNOT_PARSE_NUMBER` (`1052`).
    pub const CANNOT_PARSE_NUMBER: Self = Self(1052);
    /// `CANNOT_PARSE_BOOL` (`1053`).
    pub const CANNOT_PARSE_BOOL: Self = Self(1053);
    /// `CANNOT_PARSE_DATE` (`1054`).
    pub const CANNOT_PARSE_DATE: Self = Self(1054);
    /// `CANNOT_PARSE_DATETIME` (`1055`).
    pub const CANNOT_PARSE_DATETIME: Self = Self(1055);
    /// `CANNOT_PARSE_UUID` (`1056`).
    pub const CANNOT_PARSE_UUID: Self = Self(1056);
    /// `CANNOT_PARSE_IPV4` (`1057`).
    pub const CANNOT_PARSE_IPV4: Self = Self(1057);
    /// `CANNOT_PARSE_IPV6` (`1058`).
    pub const CANNOT_PARSE_IPV6: Self = Self(1058);
    /// `CANNOT_READ_ARRAY_FROM_TEXT` (`1059`).
    pub const CANNOT_READ_ARRAY_FROM_TEXT: Self = Self(1059);
    /// `CANNOT_READ_MAP_FROM_TEXT` (`1060`).
    pub const CANNOT_READ_MAP_FROM_TEXT: Self = Self(1060);
    /// `CANNOT_PARSE_INPUT_ASSERTION_FAILED` (`1061`).
    pub const CANNOT_PARSE_INPUT_ASSERTION_FAILED: Self = Self(1061);
    /// `CANNOT_PARSE_QUOTED_STRING` (`1062`).
    pub const CANNOT_PARSE_QUOTED_STRING: Self = Self(1062);
    /// `UNEXPECTED_DATA_AFTER_PARSED_VALUE` (`1063`).
    pub const UNEXPECTED_DATA_AFTER_PARSED_VALUE: Self = Self(1063);
    /// `ARGUMENT_OUT_OF_BOUND` (`1064`).
    pub const ARGUMENT_OUT_OF_BOUND: Self = Self(1064);
    /// `ATTEMPT_TO_READ_AFTER_EOF` (`1065`).
    pub const ATTEMPT_TO_READ_AFTER_EOF: Self = Self(1065);
    /// `UNSUPPORTED_COLLATION_LOCALE` (`1066`).
    pub const UNSUPPORTED_COLLATION_LOCALE: Self = Self(1066);
    /// `BAD_COLLATION` (`1067`).
    pub const BAD_COLLATION: Self = Self(1067);
    /// `EXPECTED_ALL_OR_DISTINCT` (`1068`).
    pub const EXPECTED_ALL_OR_DISTINCT: Self = Self(1068);
    /// `TOO_DEEP_RECURSION` (`1069`).
    pub const TOO_DEEP_RECURSION: Self = Self(1069);
    /// `INVALID_LIMIT_EXPRESSION` (`1070`).
    pub const INVALID_LIMIT_EXPRESSION: Self = Self(1070);
    /// `UNKNOWN_STORAGE` (`1071`).
    pub const UNKNOWN_STORAGE: Self = Self(1071);
    /// `UNKNOWN_INDEX_TYPE` (`1072`).
    pub const UNKNOWN_INDEX_TYPE: Self = Self(1072);
    /// `UNKNOWN_SETTING` (`1073`).
    pub const UNKNOWN_SETTING: Self = Self(1073);
    /// `INVALID_SETTING_VALUE` (`1074`).
    pub const INVALID_SETTING_VALUE: Self = Self(1074);
    /// `INVALID_ENGINE_ARGUMENTS` (`1075`).
    pub const INVALID_ENGINE_ARGUMENTS: Self = Self(1075);
    /// `TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE` (`1078`).
    pub const TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE: Self = Self(1078);
    /// `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` (`1079`).
    pub const UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE: Self = Self(1079);
    /// `SORTING_KEY_NOT_SUPPORTED_BY_ENGINE` (`1085`).
    pub const SORTING_KEY_NOT_SUPPORTED_BY_ENGINE: Self = Self(1085);
    /// `COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE` (`1086`).
    pub const COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE: Self = Self(1086);
    /// `SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN` (`1088`).
    pub const SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN: Self = Self(1088);
    /// `DUPLICATE_SORTING_KEY_COLUMN` (`1089`).
    pub const DUPLICATE_SORTING_KEY_COLUMN: Self = Self(1089);
    /// `PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY` (`1090`).
    pub const PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY: Self = Self(1090);
    /// `TOO_MANY_PARTS` (`1091`).
    pub const TOO_MANY_PARTS: Self = Self(1091);
    /// `ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE` (`1092`).
    pub const ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE: Self = Self(1092);
    /// `READONLY_SETTING` (`1093`).
    pub const READONLY_SETTING: Self = Self(1093);
    /// `SETTING_CONSTRAINT_VIOLATION` (`1094`).
    pub const SETTING_CONSTRAINT_VIOLATION: Self = Self(1094);
    /// `MERGES_STOPPED` (`1095`).
    pub const MERGES_STOPPED: Self = Self(1095);
    /// `ALTER_OF_COLUMN_IS_FORBIDDEN` (`1096`).
    pub const ALTER_OF_COLUMN_IS_FORBIDDEN: Self = Self(1096);
    /// `CANNOT_UPDATE_COLUMN` (`1097`).
    pub const CANNOT_UPDATE_COLUMN: Self = Self(1097);
    /// `UNFINISHED` (`1098`).
    pub const UNFINISHED: Self = Self(1098);
    /// `MULTIPLE_ASSIGNMENTS_TO_COLUMN` (`1099`).
    pub const MULTIPLE_ASSIGNMENTS_TO_COLUMN: Self = Self(1099);
    /// `NOT_FOUND_COLUMN_IN_BLOCK` (`1100`).
    pub const NOT_FOUND_COLUMN_IN_BLOCK: Self = Self(1100);
    /// `NOT_AN_AGGREGATE` (`1101`).
    pub const NOT_AN_AGGREGATE: Self = Self(1101);
    /// `FUNCTION_THROW_IF_VALUE_IS_NON_ZERO` (`1102`).
    pub const FUNCTION_THROW_IF_VALUE_IS_NON_ZERO: Self = Self(1102);
    /// `TOO_LARGE_ARRAY_SIZE` (`1103`).
    pub const TOO_LARGE_ARRAY_SIZE: Self = Self(1103);
    /// `CANNOT_EXTRACT_TABLE_STRUCTURE` (`1104`).
    pub const CANNOT_EXTRACT_TABLE_STRUCTURE: Self = Self(1104);
    /// `CLUSTER_DOESNT_EXIST` (`1105`).
    pub const CLUSTER_DOESNT_EXIST: Self = Self(1105);
    /// `ACCESS_DENIED` (`1106`).
    pub const ACCESS_DENIED: Self = Self(1106);
    /// `UNKNOWN_DICTIONARY` (`1107`).
    pub const UNKNOWN_DICTIONARY: Self = Self(1107);
    /// `CONCURRENT_DDL` (`1108`).
    pub const CONCURRENT_DDL: Self = Self(1108);
    /// `UNKNOWN_PROJECTION` (`1109`).
    pub const UNKNOWN_PROJECTION: Self = Self(1109);
    /// `TRANSACTION_CONFLICT` (`1110`).
    pub const TRANSACTION_CONFLICT: Self = Self(1110);
    /// `UNKNOWN_SAVEPOINT` (`1111`).
    pub const UNKNOWN_SAVEPOINT: Self = Self(1111);
    /// `UNKNOWN_QUERY_PARAMETER` (`1112`).
    pub const UNKNOWN_QUERY_PARAMETER: Self = Self(1112);
    /// `INVALID_PARAMETER_COUNT` (`1113`).
    pub const INVALID_PARAMETER_COUNT: Self = Self(1113);
    /// `PREPARED_STATEMENT_ALREADY_EXISTS` (`1114`).
    pub const PREPARED_STATEMENT_ALREADY_EXISTS: Self = Self(1114);
    /// `UNKNOWN_PREPARED_STATEMENT` (`1115`).
    pub const UNKNOWN_PREPARED_STATEMENT: Self = Self(1115);
    /// `GENERATED_ALWAYS_COLUMN` (`1116`).
    pub const GENERATED_ALWAYS_COLUMN: Self = Self(1116);
    /// `SEQUENCE_EXHAUSTED` (`1117`).
    pub const SEQUENCE_EXHAUSTED: Self = Self(1117);
    /// `TOO_MANY_GROUPING_SETS` (`1118`).
    pub const TOO_MANY_GROUPING_SETS: Self = Self(1118);
    /// `CONFLICT_TARGET_REQUIRED` (`1119`).
    pub const CONFLICT_TARGET_REQUIRED: Self = Self(1119);
    /// `MATERIALIZED_VIEW_CYCLE` (`1120`).
    pub const MATERIALIZED_VIEW_CYCLE: Self = Self(1120);
    /// `TRIGGER_RECURSION_LIMIT` (`1121`).
    pub const TRIGGER_RECURSION_LIMIT: Self = Self(1121);
    /// `PROCEDURE_RECURSION_LIMIT` (`1122`).
    pub const PROCEDURE_RECURSION_LIMIT: Self = Self(1122);
    /// `PROCEDURE_EXCEPTION` (`1123`).
    pub const PROCEDURE_EXCEPTION: Self = Self(1123);
    /// `NO_DATA_FOUND` (`1124`).
    pub const NO_DATA_FOUND: Self = Self(1124);
    /// `TOO_MANY_ROWS` (`1125`).
    pub const TOO_MANY_ROWS: Self = Self(1125);
    /// `TOO_MANY_PARTITIONS` (`1126`).
    pub const TOO_MANY_PARTITIONS: Self = Self(1126);
    /// `PARTITIONING_NOT_SUPPORTED_BY_ENGINE` (`1127`).
    pub const PARTITIONING_NOT_SUPPORTED_BY_ENGINE: Self = Self(1127);
    /// `UNKNOWN_PARTITION` (`1128`).
    pub const UNKNOWN_PARTITION: Self = Self(1128);
    /// `UNKNOWN_NODE` (`1129`).
    pub const UNKNOWN_NODE: Self = Self(1129);
    /// `NODE_ALREADY_EXISTS` (`1130`).
    pub const NODE_ALREADY_EXISTS: Self = Self(1130);
    /// `FORMAT_ERROR` (`2000`).
    pub const FORMAT_ERROR: Self = Self(2000);
    /// `CHECKSUM_DOESNT_MATCH` (`2001`).
    pub const CHECKSUM_DOESNT_MATCH: Self = Self(2001);
    /// `CANNOT_DECOMPRESS` (`2002`).
    pub const CANNOT_DECOMPRESS: Self = Self(2002);
    /// `TOO_MANY_UNEXPECTED_DATA_PARTS` (`2003`).
    pub const TOO_MANY_UNEXPECTED_DATA_PARTS: Self = Self(2003);
    /// `IO_ERROR` (`3000`).
    pub const IO_ERROR: Self = Self(3000);
    /// `DATABASE_IN_USE` (`3002`).
    pub const DATABASE_IN_USE: Self = Self(3002);
    /// `OBJECT_STORAGE_ERROR` (`3003`).
    pub const OBJECT_STORAGE_ERROR: Self = Self(3003);
    /// `OBJECT_STORAGE_READ_ONLY` (`3004`).
    pub const OBJECT_STORAGE_READ_ONLY: Self = Self(3004);
    /// `UNKNOWN_STORAGE_CONNECTION` (`3005`).
    pub const UNKNOWN_STORAGE_CONNECTION: Self = Self(3005);
    /// `CONSTRAINT_VIOLATION` (`4000`).
    pub const CONSTRAINT_VIOLATION: Self = Self(4000);
    /// `CHECK_VIOLATION` (`4004`).
    pub const CHECK_VIOLATION: Self = Self(4004);
    /// `UNIQUE_VIOLATION` (`4005`).
    pub const UNIQUE_VIOLATION: Self = Self(4005);
    /// `FOREIGN_KEY_VIOLATION` (`4006`).
    pub const FOREIGN_KEY_VIOLATION: Self = Self(4006);
    /// `UNKNOWN_ERROR` (`5000`).
    pub const UNKNOWN_ERROR: Self = Self(5000);
    /// `PROTOCOL_ERROR` (`5001`).
    pub const PROTOCOL_ERROR: Self = Self(5001);
    /// `CONFIGURATION_ERROR` (`5002`).
    pub const CONFIGURATION_ERROR: Self = Self(5002);
    /// `RESPONSE_TOO_LARGE` (`5003`).
    pub const RESPONSE_TOO_LARGE: Self = Self(5003);
    /// `INTERNAL_ERROR` (`5004`).
    pub const INTERNAL_ERROR: Self = Self(5004);
    /// `REQUEST_TOO_LARGE` (`5006`).
    pub const REQUEST_TOO_LARGE: Self = Self(5006);
    /// `AUTHENTICATION_REQUIRED` (`5007`).
    pub const AUTHENTICATION_REQUIRED: Self = Self(5007);
    /// `AUTHENTICATION_FAILED` (`5008`).
    pub const AUTHENTICATION_FAILED: Self = Self(5008);
    /// `NO_METASTORE_QUORUM` (`5009`).
    pub const NO_METASTORE_QUORUM: Self = Self(5009);
    /// `NOT_METASTORE_LEADER` (`5010`).
    pub const NOT_METASTORE_LEADER: Self = Self(5010);
    /// `SHARD_FAILOVER_IN_PROGRESS` (`5011`).
    pub const SHARD_FAILOVER_IN_PROGRESS: Self = Self(5011);
    /// `DISTRIBUTED_TX_OUTCOME_UNKNOWN` (`5012`).
    pub const DISTRIBUTED_TX_OUTCOME_UNKNOWN: Self = Self(5012);
    /// `QUERY_MEMORY_LIMIT_EXCEEDED` (`6001`).
    pub const QUERY_MEMORY_LIMIT_EXCEEDED: Self = Self(6001);
    /// `SERVER_MEMORY_LIMIT_EXCEEDED` (`6002`).
    pub const SERVER_MEMORY_LIMIT_EXCEEDED: Self = Self(6002);
    /// `TOO_MANY_QUERIES` (`6003`).
    pub const TOO_MANY_QUERIES: Self = Self(6003);
    /// `TOO_MANY_CONNECTIONS` (`6004`).
    pub const TOO_MANY_CONNECTIONS: Self = Self(6004);
    /// `TIMEOUT_EXCEEDED` (`6005`).
    pub const TIMEOUT_EXCEEDED: Self = Self(6005);
    /// `TOO_MANY_RETRIES_TO_FETCH_PARTS` (`6006`).
    pub const TOO_MANY_RETRIES_TO_FETCH_PARTS: Self = Self(6006);
    /// `QUERY_WAS_CANCELLED` (`6007`).
    pub const QUERY_WAS_CANCELLED: Self = Self(6007);
    /// `ASYNC_INSERT_QUEUE_FULL` (`6008`).
    pub const ASYNC_INSERT_QUEUE_FULL: Self = Self(6008);
    /// `ASYNC_INSERT_TIMEOUT` (`6009`).
    pub const ASYNC_INSERT_TIMEOUT: Self = Self(6009);

    /// Slice of every canonical error code defined by CoordinatorDB.
    pub const ALL: &'static [Self] = &[
        Self::SQL_ERROR,
        Self::SYNTAX_ERROR,
        Self::UNKNOWN_TABLE,
        Self::UNKNOWN_COLUMN,
        Self::UNKNOWN_DATABASE,
        Self::UNKNOWN_INDEX,
        Self::UNKNOWN_VIEW,
        Self::UNKNOWN_FUNCTION,
        Self::OBJECT_ALREADY_EXISTS,
        Self::AMBIGUOUS_COLUMN,
        Self::INVALID_ARGUMENT,
        Self::UNSUPPORTED_FEATURE,
        Self::INVALID_TRANSACTION_STATE,
        Self::READ_ONLY,
        Self::TYPE_MISMATCH,
        Self::STRING_TOO_LONG,
        Self::INCORRECT_DATA,
        Self::INCOMPLETE_INPUT,
        Self::COLUMN_COUNT_MISMATCH,
        Self::WRONG_ARGUMENT_COUNT,
        Self::FUNCTION_MISUSE,
        Self::UNKNOWN_WINDOW,
        Self::CIRCULAR_REFERENCE,
        Self::SQL_LIMIT_EXCEEDED,
        Self::INVALID_DEFINITION,
        Self::DEPENDENT_OBJECTS_EXIST,
        Self::DUPLICATE_COLUMN,
        Self::UNKNOWN_TYPE,
        Self::INVALID_TYPE_DEFINITION,
        Self::DATA_TYPE_CANNOT_BE_USED_IN_TABLES,
        Self::ILLEGAL_TYPE_OF_ARGUMENT,
        Self::NO_COMMON_TYPE,
        Self::CANNOT_CONVERT_TYPE,
        Self::CANNOT_PARSE_TEXT,
        Self::UNKNOWN_ELEMENT_OF_ENUM,
        Self::DECIMAL_OVERFLOW,
        Self::TOO_LARGE_STRING_SIZE,
        Self::ILLEGAL_DIVISION,
        Self::UNKNOWN_TIMEZONE,
        Self::SIZES_OF_ARRAYS_DONT_MATCH,
        Self::SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY,
        Self::INCORRECT_RESULT_OF_SCALAR_SUBQUERY,
        Self::CANNOT_PARSE_NUMBER,
        Self::CANNOT_PARSE_BOOL,
        Self::CANNOT_PARSE_DATE,
        Self::CANNOT_PARSE_DATETIME,
        Self::CANNOT_PARSE_UUID,
        Self::CANNOT_PARSE_IPV4,
        Self::CANNOT_PARSE_IPV6,
        Self::CANNOT_READ_ARRAY_FROM_TEXT,
        Self::CANNOT_READ_MAP_FROM_TEXT,
        Self::CANNOT_PARSE_INPUT_ASSERTION_FAILED,
        Self::CANNOT_PARSE_QUOTED_STRING,
        Self::UNEXPECTED_DATA_AFTER_PARSED_VALUE,
        Self::ARGUMENT_OUT_OF_BOUND,
        Self::ATTEMPT_TO_READ_AFTER_EOF,
        Self::UNSUPPORTED_COLLATION_LOCALE,
        Self::BAD_COLLATION,
        Self::EXPECTED_ALL_OR_DISTINCT,
        Self::TOO_DEEP_RECURSION,
        Self::INVALID_LIMIT_EXPRESSION,
        Self::UNKNOWN_STORAGE,
        Self::UNKNOWN_INDEX_TYPE,
        Self::UNKNOWN_SETTING,
        Self::INVALID_SETTING_VALUE,
        Self::INVALID_ENGINE_ARGUMENTS,
        Self::TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE,
        Self::UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE,
        Self::SORTING_KEY_NOT_SUPPORTED_BY_ENGINE,
        Self::COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE,
        Self::SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN,
        Self::DUPLICATE_SORTING_KEY_COLUMN,
        Self::PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY,
        Self::TOO_MANY_PARTS,
        Self::ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE,
        Self::READONLY_SETTING,
        Self::SETTING_CONSTRAINT_VIOLATION,
        Self::MERGES_STOPPED,
        Self::ALTER_OF_COLUMN_IS_FORBIDDEN,
        Self::CANNOT_UPDATE_COLUMN,
        Self::UNFINISHED,
        Self::MULTIPLE_ASSIGNMENTS_TO_COLUMN,
        Self::NOT_FOUND_COLUMN_IN_BLOCK,
        Self::NOT_AN_AGGREGATE,
        Self::FUNCTION_THROW_IF_VALUE_IS_NON_ZERO,
        Self::TOO_LARGE_ARRAY_SIZE,
        Self::CANNOT_EXTRACT_TABLE_STRUCTURE,
        Self::CLUSTER_DOESNT_EXIST,
        Self::ACCESS_DENIED,
        Self::UNKNOWN_DICTIONARY,
        Self::CONCURRENT_DDL,
        Self::UNKNOWN_PROJECTION,
        Self::TRANSACTION_CONFLICT,
        Self::UNKNOWN_SAVEPOINT,
        Self::UNKNOWN_QUERY_PARAMETER,
        Self::INVALID_PARAMETER_COUNT,
        Self::PREPARED_STATEMENT_ALREADY_EXISTS,
        Self::UNKNOWN_PREPARED_STATEMENT,
        Self::GENERATED_ALWAYS_COLUMN,
        Self::SEQUENCE_EXHAUSTED,
        Self::TOO_MANY_GROUPING_SETS,
        Self::CONFLICT_TARGET_REQUIRED,
        Self::MATERIALIZED_VIEW_CYCLE,
        Self::TRIGGER_RECURSION_LIMIT,
        Self::PROCEDURE_RECURSION_LIMIT,
        Self::PROCEDURE_EXCEPTION,
        Self::NO_DATA_FOUND,
        Self::TOO_MANY_ROWS,
        Self::TOO_MANY_PARTITIONS,
        Self::PARTITIONING_NOT_SUPPORTED_BY_ENGINE,
        Self::UNKNOWN_PARTITION,
        Self::UNKNOWN_NODE,
        Self::NODE_ALREADY_EXISTS,
        Self::FORMAT_ERROR,
        Self::CHECKSUM_DOESNT_MATCH,
        Self::CANNOT_DECOMPRESS,
        Self::TOO_MANY_UNEXPECTED_DATA_PARTS,
        Self::IO_ERROR,
        Self::DATABASE_IN_USE,
        Self::OBJECT_STORAGE_ERROR,
        Self::OBJECT_STORAGE_READ_ONLY,
        Self::UNKNOWN_STORAGE_CONNECTION,
        Self::CONSTRAINT_VIOLATION,
        Self::CHECK_VIOLATION,
        Self::UNIQUE_VIOLATION,
        Self::FOREIGN_KEY_VIOLATION,
        Self::UNKNOWN_ERROR,
        Self::PROTOCOL_ERROR,
        Self::CONFIGURATION_ERROR,
        Self::RESPONSE_TOO_LARGE,
        Self::INTERNAL_ERROR,
        Self::REQUEST_TOO_LARGE,
        Self::AUTHENTICATION_REQUIRED,
        Self::AUTHENTICATION_FAILED,
        Self::NO_METASTORE_QUORUM,
        Self::NOT_METASTORE_LEADER,
        Self::SHARD_FAILOVER_IN_PROGRESS,
        Self::DISTRIBUTED_TX_OUTCOME_UNKNOWN,
        Self::QUERY_MEMORY_LIMIT_EXCEEDED,
        Self::SERVER_MEMORY_LIMIT_EXCEEDED,
        Self::TOO_MANY_QUERIES,
        Self::TOO_MANY_CONNECTIONS,
        Self::TIMEOUT_EXCEEDED,
        Self::TOO_MANY_RETRIES_TO_FETCH_PARTS,
        Self::QUERY_WAS_CANCELLED,
        Self::ASYNC_INSERT_QUEUE_FULL,
        Self::ASYNC_INSERT_TIMEOUT,
    ];

    /// Returns the numeric code value.
    #[inline]
    pub const fn code(self) -> i32 {
        self.0
    }

    /// Returns the canonical `UPPER_SNAKE_CASE` engine error name, or `""` if unknown.
    pub const fn name(self) -> &'static str {
        match self.0 {
            1000 => "SQL_ERROR",
            1001 => "SYNTAX_ERROR",
            1002 => "UNKNOWN_TABLE",
            1003 => "UNKNOWN_COLUMN",
            1004 => "UNKNOWN_DATABASE",
            1005 => "UNKNOWN_INDEX",
            1006 => "UNKNOWN_VIEW",
            1008 => "UNKNOWN_FUNCTION",
            1010 => "OBJECT_ALREADY_EXISTS",
            1011 => "AMBIGUOUS_COLUMN",
            1012 => "INVALID_ARGUMENT",
            1013 => "UNSUPPORTED_FEATURE",
            1014 => "INVALID_TRANSACTION_STATE",
            1017 => "READ_ONLY",
            1018 => "TYPE_MISMATCH",
            1021 => "STRING_TOO_LONG",
            1025 => "INCORRECT_DATA",
            1026 => "INCOMPLETE_INPUT",
            1027 => "COLUMN_COUNT_MISMATCH",
            1028 => "WRONG_ARGUMENT_COUNT",
            1029 => "FUNCTION_MISUSE",
            1030 => "UNKNOWN_WINDOW",
            1031 => "CIRCULAR_REFERENCE",
            1032 => "SQL_LIMIT_EXCEEDED",
            1033 => "INVALID_DEFINITION",
            1035 => "DEPENDENT_OBJECTS_EXIST",
            1036 => "DUPLICATE_COLUMN",
            1037 => "UNKNOWN_TYPE",
            1038 => "INVALID_TYPE_DEFINITION",
            1039 => "DATA_TYPE_CANNOT_BE_USED_IN_TABLES",
            1040 => "ILLEGAL_TYPE_OF_ARGUMENT",
            1041 => "NO_COMMON_TYPE",
            1042 => "CANNOT_CONVERT_TYPE",
            1043 => "CANNOT_PARSE_TEXT",
            1044 => "UNKNOWN_ELEMENT_OF_ENUM",
            1045 => "DECIMAL_OVERFLOW",
            1046 => "TOO_LARGE_STRING_SIZE",
            1047 => "ILLEGAL_DIVISION",
            1048 => "UNKNOWN_TIMEZONE",
            1049 => "SIZES_OF_ARRAYS_DONT_MATCH",
            1050 => "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY",
            1051 => "INCORRECT_RESULT_OF_SCALAR_SUBQUERY",
            1052 => "CANNOT_PARSE_NUMBER",
            1053 => "CANNOT_PARSE_BOOL",
            1054 => "CANNOT_PARSE_DATE",
            1055 => "CANNOT_PARSE_DATETIME",
            1056 => "CANNOT_PARSE_UUID",
            1057 => "CANNOT_PARSE_IPV4",
            1058 => "CANNOT_PARSE_IPV6",
            1059 => "CANNOT_READ_ARRAY_FROM_TEXT",
            1060 => "CANNOT_READ_MAP_FROM_TEXT",
            1061 => "CANNOT_PARSE_INPUT_ASSERTION_FAILED",
            1062 => "CANNOT_PARSE_QUOTED_STRING",
            1063 => "UNEXPECTED_DATA_AFTER_PARSED_VALUE",
            1064 => "ARGUMENT_OUT_OF_BOUND",
            1065 => "ATTEMPT_TO_READ_AFTER_EOF",
            1066 => "UNSUPPORTED_COLLATION_LOCALE",
            1067 => "BAD_COLLATION",
            1068 => "EXPECTED_ALL_OR_DISTINCT",
            1069 => "TOO_DEEP_RECURSION",
            1070 => "INVALID_LIMIT_EXPRESSION",
            1071 => "UNKNOWN_STORAGE",
            1072 => "UNKNOWN_INDEX_TYPE",
            1073 => "UNKNOWN_SETTING",
            1074 => "INVALID_SETTING_VALUE",
            1075 => "INVALID_ENGINE_ARGUMENTS",
            1078 => "TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE",
            1079 => "UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE",
            1085 => "SORTING_KEY_NOT_SUPPORTED_BY_ENGINE",
            1086 => "COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE",
            1088 => "SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN",
            1089 => "DUPLICATE_SORTING_KEY_COLUMN",
            1090 => "PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY",
            1091 => "TOO_MANY_PARTS",
            1092 => "ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE",
            1093 => "READONLY_SETTING",
            1094 => "SETTING_CONSTRAINT_VIOLATION",
            1095 => "MERGES_STOPPED",
            1096 => "ALTER_OF_COLUMN_IS_FORBIDDEN",
            1097 => "CANNOT_UPDATE_COLUMN",
            1098 => "UNFINISHED",
            1099 => "MULTIPLE_ASSIGNMENTS_TO_COLUMN",
            1100 => "NOT_FOUND_COLUMN_IN_BLOCK",
            1101 => "NOT_AN_AGGREGATE",
            1102 => "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO",
            1103 => "TOO_LARGE_ARRAY_SIZE",
            1104 => "CANNOT_EXTRACT_TABLE_STRUCTURE",
            1105 => "CLUSTER_DOESNT_EXIST",
            1106 => "ACCESS_DENIED",
            1107 => "UNKNOWN_DICTIONARY",
            1108 => "CONCURRENT_DDL",
            1109 => "UNKNOWN_PROJECTION",
            1110 => "TRANSACTION_CONFLICT",
            1111 => "UNKNOWN_SAVEPOINT",
            1112 => "UNKNOWN_QUERY_PARAMETER",
            1113 => "INVALID_PARAMETER_COUNT",
            1114 => "PREPARED_STATEMENT_ALREADY_EXISTS",
            1115 => "UNKNOWN_PREPARED_STATEMENT",
            1116 => "GENERATED_ALWAYS_COLUMN",
            1117 => "SEQUENCE_EXHAUSTED",
            1118 => "TOO_MANY_GROUPING_SETS",
            1119 => "CONFLICT_TARGET_REQUIRED",
            1120 => "MATERIALIZED_VIEW_CYCLE",
            1121 => "TRIGGER_RECURSION_LIMIT",
            1122 => "PROCEDURE_RECURSION_LIMIT",
            1123 => "PROCEDURE_EXCEPTION",
            1124 => "NO_DATA_FOUND",
            1125 => "TOO_MANY_ROWS",
            1126 => "TOO_MANY_PARTITIONS",
            1127 => "PARTITIONING_NOT_SUPPORTED_BY_ENGINE",
            1128 => "UNKNOWN_PARTITION",
            1129 => "UNKNOWN_NODE",
            1130 => "NODE_ALREADY_EXISTS",
            2000 => "FORMAT_ERROR",
            2001 => "CHECKSUM_DOESNT_MATCH",
            2002 => "CANNOT_DECOMPRESS",
            2003 => "TOO_MANY_UNEXPECTED_DATA_PARTS",
            3000 => "IO_ERROR",
            3002 => "DATABASE_IN_USE",
            3003 => "OBJECT_STORAGE_ERROR",
            3004 => "OBJECT_STORAGE_READ_ONLY",
            3005 => "UNKNOWN_STORAGE_CONNECTION",
            4000 => "CONSTRAINT_VIOLATION",
            4004 => "CHECK_VIOLATION",
            4005 => "UNIQUE_VIOLATION",
            4006 => "FOREIGN_KEY_VIOLATION",
            5000 => "UNKNOWN_ERROR",
            5001 => "PROTOCOL_ERROR",
            5002 => "CONFIGURATION_ERROR",
            5003 => "RESPONSE_TOO_LARGE",
            5004 => "INTERNAL_ERROR",
            5006 => "REQUEST_TOO_LARGE",
            5007 => "AUTHENTICATION_REQUIRED",
            5008 => "AUTHENTICATION_FAILED",
            5009 => "NO_METASTORE_QUORUM",
            5010 => "NOT_METASTORE_LEADER",
            5011 => "SHARD_FAILOVER_IN_PROGRESS",
            5012 => "DISTRIBUTED_TX_OUTCOME_UNKNOWN",
            6001 => "QUERY_MEMORY_LIMIT_EXCEEDED",
            6002 => "SERVER_MEMORY_LIMIT_EXCEEDED",
            6003 => "TOO_MANY_QUERIES",
            6004 => "TOO_MANY_CONNECTIONS",
            6005 => "TIMEOUT_EXCEEDED",
            6006 => "TOO_MANY_RETRIES_TO_FETCH_PARTS",
            6007 => "QUERY_WAS_CANCELLED",
            6008 => "ASYNC_INSERT_QUEUE_FULL",
            6009 => "ASYNC_INSERT_TIMEOUT",
            _ => "",
        }
    }

    /// Returns the canonical error category derived from `code / 1000`.
    pub const fn category(self) -> &'static str {
        match self.0 / 1000 {
            1 => "sql",
            2 => "format",
            3 => "io",
            4 => "constraint",
            5 => "server",
            6 => "resource_limit",
            _ => "unknown",
        }
    }

    /// Returns the HTTP status code mapped by the CoordinatorDB HTTP server for this error.
    pub const fn http_status(self) -> u16 {
        match self.0 {
            1017 => 403,
            1106 => 403,
            1110 => 409,
            3000 => 500,
            5004 => 500,
            5007 => 401,
            5008 => 401,
            6003 => 503,
            6004 => 503,
            6005 => 504,
            6008 => 503,
            6009 => 504,
            _ => 400,
        }
    }

    /// Returns `true` when this error code is transient/retryable per `spec/error_codes.json`.
    pub const fn is_retryable(self) -> bool {
        matches!(
            self.0,
            1091 | 1108 | 1110 | 5009 | 5010 | 5011 | 6003 | 6004 | 6005
        )
    }

    /// Returns `true` when this error indicates a cluster leader/shard failover event.
    pub const fn is_cluster_failover(self) -> bool {
        matches!(self.0, 5009..=5011)
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.name();
        if name.is_empty() {
            write!(f, "{}", self.0)
        } else {
            write!(f, "{} ({})", self.0, name)
        }
    }
}

/// Deterministic typed classification for CoordinatorDB server errors
/// (`CLIENT_CONTRACT.md` §9.5 and `spec/conformance.json::error_subtypes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ServerErrorKind {
    /// Authentication missing or failed (`5007`, `5008`, or HTTP `401`).
    Authentication,
    /// Read-only or access denied (`1017`, `1106`, or HTTP `403`).
    Permission,
    /// MVCC transaction write conflict (`1110`, or HTTP `409`).
    TransactionConflict,
    /// Table/column constraint violation (`4000..=4999`).
    ConstraintViolation,
    /// Resource limit / throttling / timeout (`1091`, `6000..=6999`, or HTTP `503`/`504`).
    RateLimit,
    /// Cluster metastore or shard failover (`5009`, `5010`, `5011`).
    ClusterFailover,
    /// SQL syntax, schema, type, or semantic error (remaining `1000..=1999`).
    Sql,
    /// Other server, format, I/O, internal, or unparsed proxy error.
    Coordinator,
}

impl ServerErrorKind {
    /// Canonical lowercase subtype identifier matching `spec/conformance.json::error_subtypes`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Authentication => "authentication",
            Self::Permission => "permission",
            Self::TransactionConflict => "transaction_conflict",
            Self::ConstraintViolation => "constraint_violation",
            Self::RateLimit => "rate_limit",
            Self::ClusterFailover => "cluster_failover",
            Self::Sql => "sql",
            Self::Coordinator => "coordinator",
        }
    }
}

impl fmt::Display for ServerErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Structured error returned by the CoordinatorDB HTTP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    /// HTTP response status code (e.g. `400`, `401`, `403`, `409`, `503`, `504`).
    pub http_status: u16,
    /// Stable numeric CoordinatorDB error code (`ErrorCode::UNKNOWN` / `0` for raw non-engine HTTP errors).
    pub code: ErrorCode,
    /// Canonical `UPPER_SNAKE_CASE` error name parsed from the exception line (empty for non-engine errors).
    pub name: String,
    /// Human-readable server error message.
    pub message: String,
    /// Complete raw HTTP response body.
    pub raw: String,
    /// Value of `X-CoordinatorDB-In-Transaction` response header when present.
    pub in_transaction: Option<bool>,
    /// Parsed `Retry-After` response header delay when present (RFC 9110 delta-seconds or HTTP-date).
    pub retry_after: Option<Duration>,
}

impl ServerError {
    /// Attaches a parsed `Retry-After` delay to this server error.
    pub fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        self.retry_after = retry_after;
        self
    }
    /// Classifies this server error deterministically into a [`ServerErrorKind`]
    /// following the strict top-to-bottom precedence in `CLIENT_CONTRACT.md` §9.5.
    pub const fn kind(&self) -> ServerErrorKind {
        let code = self.code.0;
        if code == 5007 || code == 5008 || self.http_status == 401 {
            return ServerErrorKind::Authentication;
        }
        if code == 1017 || code == 1106 || self.http_status == 403 {
            return ServerErrorKind::Permission;
        }
        if code == 1110 || self.http_status == 409 {
            return ServerErrorKind::TransactionConflict;
        }
        if code >= 4000 && code <= 4999 {
            return ServerErrorKind::ConstraintViolation;
        }
        if code == 1091
            || (code >= 6000 && code <= 6999)
            || self.http_status == 503
            || self.http_status == 504
        {
            return ServerErrorKind::RateLimit;
        }
        if code == 5009 || code == 5010 || code == 5011 {
            return ServerErrorKind::ClusterFailover;
        }
        if code >= 1000 && code <= 1999 {
            return ServerErrorKind::Sql;
        }
        ServerErrorKind::Coordinator
    }

    /// Alias for [`ServerError::kind`].
    pub const fn subtype(&self) -> ServerErrorKind {
        self.kind()
    }

    /// Returns `true` if this error matches the given canonical numeric [`ErrorCode`].
    pub fn is_code(&self, code: ErrorCode) -> bool {
        self.code == code
    }

    /// Alias for [`ServerError::is_code`].
    pub fn has_code(&self, code: ErrorCode) -> bool {
        self.code == code
    }

    /// Returns the error category (`sql`, `format`, `io`, `constraint`, `server`, `resource_limit`, `unknown`).
    pub fn category(&self) -> &'static str {
        self.code.category()
    }

    /// Returns `true` when the error is retryable according to the CoordinatorDB Client Contract.
    pub fn is_retryable(&self) -> bool {
        self.code.is_retryable() || matches!(self.http_status, 409 | 503 | 504)
    }

    /// Returns `true` when classified as [`ServerErrorKind::Authentication`].
    pub const fn is_authentication(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::Authentication)
    }

    /// Returns `true` when classified as [`ServerErrorKind::Permission`].
    pub const fn is_permission(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::Permission)
    }

    /// Returns `true` when classified as [`ServerErrorKind::TransactionConflict`].
    pub const fn is_transaction_conflict(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::TransactionConflict)
    }

    /// Returns `true` when classified as [`ServerErrorKind::ConstraintViolation`].
    pub const fn is_constraint_violation(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::ConstraintViolation)
    }

    /// Returns `true` when classified as [`ServerErrorKind::RateLimit`].
    pub const fn is_rate_limit(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::RateLimit)
    }

    /// Returns `true` when classified as [`ServerErrorKind::ClusterFailover`] (`5009`, `5010`, `5011`).
    pub const fn is_cluster_failover(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::ClusterFailover)
    }

    /// Returns `true` when classified as [`ServerErrorKind::Sql`].
    pub const fn is_sql(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::Sql)
    }

    /// Returns `true` when classified as [`ServerErrorKind::Coordinator`].
    pub const fn is_coordinator(&self) -> bool {
        matches!(self.kind(), ServerErrorKind::Coordinator)
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.code.0 != 0 {
            write!(
                f,
                "CoordinatorDB::Exception [code={} name={}]: {} (HTTP {})",
                self.code.0, self.name, self.message, self.http_status
            )
        } else {
            write!(
                f,
                "CoordinatorDB HTTP {}: {}",
                self.http_status, self.message
            )
        }
    }
}

impl std::error::Error for ServerError {}

/// Parses a CoordinatorDB HTTP error response body into a structured [`ServerError`].
///
/// Recognizes the canonical engine exception format:
/// `CoordinatorDB::Exception [code=<int> name=<UPPER_SNAKE>]: <message>`
///
/// # Examples
///
/// ```
/// use coordinatordb::{parse_server_error, ErrorCode, ServerErrorKind};
///
/// let err = parse_server_error(
///     400,
///     "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Table default.missing does not exist",
///     Some(false),
/// );
/// assert_eq!(err.code, ErrorCode::UNKNOWN_TABLE);
/// assert_eq!(err.kind(), ServerErrorKind::Sql);
/// assert!(err.is_sql());
/// ```
pub fn parse_server_error(
    http_status: u16,
    body: &str,
    in_transaction: Option<bool>,
) -> ServerError {
    let trimmed = body.trim();
    if let Some(rest) = trimmed.strip_prefix("CoordinatorDB::Exception") {
        if let Some(bracket_start) = rest.find('[') {
            let after_open = &rest[bracket_start + 1..];
            if let Some(bracket_end) = after_open.find(']') {
                let header = &after_open[..bracket_end];
                let mut parsed_code: Option<i32> = None;
                let mut parsed_name: Option<&str> = None;
                for token in header.split_whitespace() {
                    if let Some(v) = token.strip_prefix("code=") {
                        parsed_code = v.parse::<i32>().ok();
                    } else if let Some(v) = token.strip_prefix("name=") {
                        parsed_name = Some(v);
                    }
                }
                let tail = after_open[bracket_end + 1..].trim_start();
                let msg = tail.strip_prefix(':').map(str::trim).unwrap_or(tail);
                if let (Some(code_num), Some(name)) = (parsed_code, parsed_name) {
                    return ServerError {
                        http_status,
                        code: ErrorCode(code_num),
                        name: name.to_string(),
                        message: msg.to_string(),
                        raw: body.to_string(),
                        in_transaction,
                        retry_after: None,
                    };
                }
            }
        }
    }

    let message = if trimmed.is_empty() {
        format!("HTTP error {http_status}")
    } else {
        trimmed.to_string()
    };
    ServerError {
        http_status,
        code: ErrorCode::UNKNOWN,
        name: String::new(),
        message,
        raw: body.to_string(),
        in_transaction,
        retry_after: None,
    }
}

/// Parses an HTTP `Retry-After` header value per RFC 9110 §10.2.3.
///
/// Supports both:
/// - non-negative integer delta-seconds (e.g. `"5"` -> `5s`, `"0"` -> `0s`)
/// - IMF-fixdate HTTP-date (e.g. `"Wed, 21 Oct 2026 07:28:00 GMT"` -> `max(0, target - now)`)
///
/// Returns `None` for empty, negative, or malformed header values.
///
/// # Examples
///
/// ```
/// use std::time::{Duration, UNIX_EPOCH};
/// use coordinatordb::parse_retry_after;
///
/// let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
/// assert_eq!(parse_retry_after("5", now), Some(Duration::from_secs(5)));
/// assert_eq!(parse_retry_after("0", now), Some(Duration::ZERO));
/// assert_eq!(parse_retry_after("not-a-date", now), None);
/// ```
pub fn parse_retry_after(header: &str, now: SystemTime) -> Option<Duration> {
    let trimmed = header.trim();
    if trimmed.is_empty() {
        return None;
    }

    // 1. Delta-seconds: strictly non-negative ASCII digits.
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let secs: u64 = trimmed.parse().ok()?;
        return Some(Duration::from_secs(secs));
    }

    // 2. IMF-fixdate HTTP-date: "Wed, 21 Oct 2026 07:28:00 GMT"
    let epoch_secs = parse_imf_fixdate(trimmed)?;
    if epoch_secs <= 0 {
        return Some(Duration::ZERO);
    }
    let target = UNIX_EPOCH.checked_add(Duration::from_secs(epoch_secs as u64))?;
    Some(target.duration_since(now).unwrap_or(Duration::ZERO))
}

fn parse_imf_fixdate(s: &str) -> Option<i64> {
    // Format: "Mon, 21 Oct 2026 07:28:00 GMT"
    let (dow, rest) = s.split_once(',')?;
    if !matches!(
        dow.trim(),
        "Mon" | "Tue" | "Wed" | "Thu" | "Fri" | "Sat" | "Sun"
    ) {
        return None;
    }
    let parts: Vec<&str> = rest.split_whitespace().collect();
    if parts.len() != 5 || parts[4] != "GMT" {
        return None;
    }
    if parts[0].len() != 2 || !parts[0].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let day: u32 = parts[0].parse().ok()?;
    let month: u32 = match parts[1] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    if parts[2].len() != 4 || !parts[2].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year: i64 = parts[2].parse().ok()?;
    if day == 0 || day > days_in_month(year, month) {
        return None;
    }

    let time_parts: Vec<&str> = parts[3].split(':').collect();
    if time_parts.len() != 3
        || time_parts
            .iter()
            .any(|p| p.len() != 2 || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let hour: i64 = time_parts[0].parse().ok()?;
    let minute: i64 = time_parts[1].parse().ok()?;
    let second: i64 = time_parts[2].parse().ok()?;
    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=60).contains(&second) {
        return None;
    }

    let days = days_from_civil(year, month, day);
    days.checked_mul(86_400)?
        .checked_add(hour * 3_600)?
        .checked_add(minute * 60)?
        .checked_add(second.min(59))
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

/// Top-level error type returned by all CoordinatorDB client operations.
///
/// Use helper predicates such as [`Error::is_authentication`], [`Error::is_permission`],
/// [`Error::is_transaction_conflict`], [`Error::is_constraint_violation`], [`Error::is_rate_limit`],
/// [`Error::is_cluster_failover`], [`Error::is_code`], and [`Error::as_server`] to handle server
/// errors deterministically without matching on raw text.
///
/// # Examples
///
/// ```
/// use coordinatordb::{parse_server_error, Error, ErrorCode, ServerErrorKind};
///
/// let srv = parse_server_error(
///     409,
///     "CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: Write conflict",
///     Some(true),
/// );
/// let err = Error::Server(srv);
/// assert!(err.is_transaction_conflict());
/// assert!(err.is_code(ErrorCode::TRANSACTION_CONFLICT));
/// assert_eq!(err.server_kind(), Some(ServerErrorKind::TransactionConflict));
/// ```
#[derive(Debug)]
pub enum Error {
    /// Structured error returned by the CoordinatorDB server.
    Server(ServerError),
    /// Invalid DSN, option, or configuration conflict.
    InvalidConfig(String),
    /// Network/TCP/TLS transport error.
    Connection {
        /// Human-readable description.
        message: String,
        /// `true` only when connection/dial failed strictly before any request bytes were sent.
        dial_failed: bool,
        /// `true` when the transport failure was caused by a timeout.
        timed_out: bool,
        /// Optional underlying source error.
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    /// Request or connect deadline exceeded.
    Timeout(String),
    /// HTTP/TSV wire protocol violation (e.g. redirect, headerless TSV, truncated row).
    Protocol(String),
    /// Value/column/composite decoding failure.
    Decode(String),
    /// Query expected at least one row (`one()`, `scalar()`), but returned 0 rows.
    NoRows,
    /// Query expected exactly one row (`one()`), but returned more than 1 row.
    TooManyRows,
    /// Client or resource handle has been closed.
    Closed,
    /// Another streaming cursor or batch is currently active on this stateful session.
    SessionBusy,
    /// Stateful session has already been closed.
    SessionClosed,
    /// Transaction has already been committed or rolled back.
    TxDone,
    /// Requested transaction isolation level is not supported by CoordinatorDB.
    UnsupportedIsolation(String),
    /// Empty or invalid savepoint name.
    InvalidSavepoint(String),
    /// Underlying I/O error.
    Io(io::Error),
}

impl Error {
    /// Returns the underlying [`ServerError`] if this is [`Error::Server`].
    pub fn as_server(&self) -> Option<&ServerError> {
        match self {
            Self::Server(s) => Some(s),
            _ => None,
        }
    }

    /// Returns the [`ServerErrorKind`] if this is [`Error::Server`].
    pub fn server_kind(&self) -> Option<ServerErrorKind> {
        self.as_server().map(ServerError::kind)
    }

    /// Returns `true` if this is a server error with the given canonical [`ErrorCode`].
    pub fn is_code(&self, code: ErrorCode) -> bool {
        self.as_server().is_some_and(|s| s.code == code)
    }

    /// Alias for [`Error::is_code`].
    pub fn has_code(&self, code: ErrorCode) -> bool {
        self.is_code(code)
    }

    /// Returns `true` if this error is retryable on safe/idempotent operations.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Server(s) => s.is_retryable(),
            Self::Connection { .. } | Self::Timeout(_) => true,
            _ => false,
        }
    }

    /// Returns `true` if this is an authentication server error (`5007`, `5008`, HTTP `401`).
    pub fn is_authentication(&self) -> bool {
        self.as_server().is_some_and(ServerError::is_authentication)
    }

    /// Returns `true` if this is a permission server error (`1017`, `1106`, HTTP `403`).
    pub fn is_permission(&self) -> bool {
        self.as_server().is_some_and(ServerError::is_permission)
    }

    /// Returns `true` if this is a transaction conflict server error (`1110`, HTTP `409`).
    pub fn is_transaction_conflict(&self) -> bool {
        self.as_server()
            .is_some_and(ServerError::is_transaction_conflict)
    }

    /// Returns `true` if this is a constraint violation server error (`4000..=4999`).
    pub fn is_constraint_violation(&self) -> bool {
        self.as_server()
            .is_some_and(ServerError::is_constraint_violation)
    }

    /// Returns `true` if this is a rate-limit / resource-limit server error (`1091`, `6000..=6999`, HTTP `503`/`504`).
    pub fn is_rate_limit(&self) -> bool {
        self.as_server().is_some_and(ServerError::is_rate_limit)
    }

    /// Returns `true` if this error indicates cluster leader/shard failover (`5009`/`5010`/`5011`).
    pub fn is_cluster_failover(&self) -> bool {
        self.as_server()
            .is_some_and(ServerError::is_cluster_failover)
    }

    /// Returns `true` if this is a SQL server error (remaining `1000..=1999`).
    pub fn is_sql(&self) -> bool {
        self.as_server().is_some_and(ServerError::is_sql)
    }

    /// Returns `true` if this is a general CoordinatorDB server error (`ServerErrorKind::Coordinator`).
    pub fn is_coordinator(&self) -> bool {
        self.as_server().is_some_and(ServerError::is_coordinator)
    }

    /// Returns `true` if this is a transport/connection or timeout error.
    pub fn is_connection(&self) -> bool {
        matches!(self, Self::Connection { .. } | Self::Timeout(_))
    }

    /// Returns `true` if this is a client-side lifecycle, config, or cursor contract error.
    pub fn is_client(&self) -> bool {
        matches!(
            self,
            Self::InvalidConfig(_)
                | Self::Protocol(_)
                | Self::Decode(_)
                | Self::NoRows
                | Self::TooManyRows
                | Self::Closed
                | Self::SessionBusy
                | Self::SessionClosed
                | Self::TxDone
                | Self::UnsupportedIsolation(_)
                | Self::InvalidSavepoint(_)
        )
    }

    /// Returns `true` if this is [`Error::NoRows`].
    pub fn is_no_rows(&self) -> bool {
        matches!(self, Self::NoRows)
    }

    /// Returns `true` if this is [`Error::TooManyRows`].
    pub fn is_too_many_rows(&self) -> bool {
        matches!(self, Self::TooManyRows)
    }

    /// Returns `true` ONLY when a transport dial/connect failure occurred strictly before any bytes were sent.
    pub fn is_dial_failed(&self) -> bool {
        matches!(
            self,
            Self::Connection {
                dial_failed: true,
                ..
            }
        )
    }

    /// Alias for [`Error::is_dial_failed`].
    pub fn is_pre_connect(&self) -> bool {
        self.is_dial_failed()
    }

    /// Returns `true` if this error represents a timeout (`Error::Timeout` or `Error::Connection { timed_out: true, .. }`).
    pub fn is_timed_out(&self) -> bool {
        matches!(
            self,
            Self::Timeout(_)
                | Self::Connection {
                    timed_out: true,
                    ..
                }
        )
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server(s) => write!(f, "{s}"),
            Self::InvalidConfig(m) => write!(f, "coordinatordb: invalid config: {m}"),
            Self::Connection { message, .. } => {
                write!(f, "coordinatordb: connection error: {message}")
            }
            Self::Timeout(m) => write!(f, "coordinatordb: timeout: {m}"),
            Self::Protocol(m) => write!(f, "coordinatordb: protocol error: {m}"),
            Self::Decode(m) => write!(f, "coordinatordb: decode error: {m}"),
            Self::NoRows => write!(f, "coordinatordb: query returned no rows"),
            Self::TooManyRows => {
                write!(f, "coordinatordb: query returned more than one row")
            }
            Self::Closed => write!(f, "coordinatordb: client is closed"),
            Self::SessionBusy => write!(
                f,
                "coordinatordb: session busy (close active streaming rows/export before starting another request)"
            ),
            Self::SessionClosed => write!(f, "coordinatordb: session is closed"),
            Self::TxDone => write!(f, "coordinatordb: transaction is already finished"),
            Self::UnsupportedIsolation(l) => write!(
                f,
                "coordinatordb: unsupported transaction isolation level {l:?} (only DEFAULT, REPEATABLE READ, and SNAPSHOT are supported)"
            ),
            Self::InvalidSavepoint(m) => write!(f, "coordinatordb: invalid savepoint: {m}"),
            Self::Io(e) => write!(f, "coordinatordb: io error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Server(s) => Some(s),
            Self::Connection {
                source: Some(s), ..
            } => Some(s.as_ref()),
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}
