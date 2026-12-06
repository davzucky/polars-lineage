//! Stream join options or IPC paths from Polars' serialized DSL.

use polars_lineage_core::ir::JoinValidation;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::mem;

use super::{join_validation::JoinOptions, scan::IpcScan};

const MAX_SERIALIZED_BYTES: usize = 1024 * 1024;

#[pyclass]
#[derive(Default)]
pub(super) struct PlanWriter {
    parser: Parser,
    failed: bool,
    bytes_seen: usize,
}

#[pymethods]
impl PlanWriter {
    fn write(&mut self, data: &[u8]) -> PyResult<usize> {
        self.bytes_seen = self.bytes_seen.saturating_add(data.len());
        if !self.parser.read_scans && self.bytes_seen > MAX_SERIALIZED_BYTES {
            self.failed = true;
            return Err(PyValueError::new_err(
                "Polars join plan exceeds the JSON byte budget",
            ));
        }
        if !self.failed {
            self.failed = self.parser.write(data).is_none();
        }
        if self.failed {
            return Err(PyValueError::new_err(
                "invalid or unsupported Polars plan JSON",
            ));
        }
        Ok(data.len())
    }
}

impl PlanWriter {
    pub(super) fn for_ipc() -> Self {
        Self {
            parser: Parser {
                read_scans: true,
                ..Parser::default()
            },
            ..Self::default()
        }
    }

    pub(super) fn take_joins(&mut self) -> Option<Vec<(JoinOptions, JoinValidation)>> {
        if self.failed {
            return None;
        }
        self.parser.finish_joins()
    }

    pub(super) fn take_ipc_scans(&mut self) -> Option<Vec<IpcScan>> {
        if self.failed {
            return None;
        }
        self.parser.finish()?;
        Some(
            mem::take(&mut self.parser.scans)
                .into_iter()
                .filter_map(|scan| {
                    scan.is_ipc.then(|| IpcScan {
                        paths: scan.paths.unwrap_or_default(),
                        row_index: scan.row_index,
                        include_file_paths: scan.include_file_paths,
                    })
                })
                .filter(|scan| !scan.paths.is_empty())
                .collect(),
        )
    }
}

#[derive(Clone, Copy)]
enum Slot {
    Skip,
    Plan,
    Plans,
    Node(Option<usize>),
    DataFrame,
    FrameBytes,
    Options(usize),
    Args(usize),
    How(usize),
    Suffix(usize),
    Validation(usize),
    Scan(usize),
    Sources(usize),
    Paths(usize),
    Path(usize),
    ScanType(usize),
    ScanArgs(usize),
    RowIndex(usize),
    ScanString(usize, ScanField),
}

impl Slot {
    fn needs_string(self) -> bool {
        matches!(
            self,
            Self::How(_) | Self::Suffix(_) | Self::Validation(_) | Self::ScanString(..)
        )
    }
}

#[derive(Clone, Copy)]
enum ScanField {
    Path,
    RowIndex,
    IncludeFilePaths,
}

enum State {
    Value(Slot),
    Key(Slot, bool),
    Colon(Slot),
    ObjectNext(Slot),
    ArrayItem(Slot, bool),
    ArrayNext(Slot),
}

enum Token {
    Punctuation(u8),
    String(Option<String>),
    Atom,
}

#[derive(Default)]
enum Lex {
    #[default]
    Start,
    Atom,
    FrameBytes(FrameBytes),
    String {
        capture: bool,
        escape: bool,
        hex: u8,
        utf8: Utf8,
    },
}

enum FrameBytes {
    First,
    Next,
    Number(u16),
    Separator,
}

impl FrameBytes {
    fn push(&mut self, byte: u8) -> Option<bool> {
        use FrameBytes::*;

        match (&*self, byte) {
            (First | Number(_) | Separator, b']') => return Some(true),
            (First | Next, b'0'..=b'9') => *self = Number(u16::from(byte - b'0')),
            (Number(value), b'0'..=b'9') if *value != 0 => {
                let value = value * 10 + u16::from(byte - b'0');
                *self = Number(u16::from(u8::try_from(value).ok()?));
            }
            (Number(_) | Separator, b',') => *self = Next,
            (Number(_), b' ' | b'\n' | b'\r' | b'\t') => *self = Separator,
            (_, b' ' | b'\n' | b'\r' | b'\t') => {}
            _ => return None,
        }
        Some(false)
    }
}

#[derive(Default)]
struct Utf8 {
    bytes: [u8; 4],
    len: usize,
    width: usize,
}

impl Utf8 {
    fn push(&mut self, byte: u8) -> Option<()> {
        if self.len == 0 {
            self.width = match byte {
                0xc2..=0xdf => 2,
                0xe0..=0xef => 3,
                0xf0..=0xf4 => 4,
                _ => return None,
            };
        } else if !(0x80..=0xbf).contains(&byte) {
            return None;
        }
        self.bytes[self.len] = byte;
        self.len += 1;
        if self.len == self.width {
            std::str::from_utf8(&self.bytes[..self.len]).ok()?;
            self.len = 0;
        }
        Some(())
    }
}

#[derive(Default)]
struct Join {
    how: Option<String>,
    suffix: Option<String>,
    validation: Option<JoinValidation>,
}

#[derive(Default)]
struct Scan {
    is_ipc: bool,
    paths: Option<Vec<String>>,
    row_index: Option<String>,
    include_file_paths: Option<String>,
}

struct Parser {
    // Each entry is the next grammar state after finishing a nested value.
    stack: Vec<State>,
    joins: Vec<Join>,
    read_scans: bool,
    scans: Vec<Scan>,
    lex: Lex,
    token: Vec<u8>,
}

impl Default for Parser {
    fn default() -> Self {
        Self {
            stack: vec![State::Value(Slot::Plan)],
            joins: Vec::new(),
            read_scans: false,
            scans: Vec::new(),
            lex: Lex::Start,
            token: Vec::new(),
        }
    }
}

impl Parser {
    fn write(&mut self, chunk: &[u8]) -> Option<()> {
        for &byte in chunk {
            match &mut self.lex {
                Lex::FrameBytes(frame) => {
                    // The IPC reader only needs the position of this in-memory
                    // scan. Polars writes its frame as an array of decimal bytes.
                    if frame.push(byte)? {
                        self.lex = Lex::Start;
                    }
                    continue;
                }
                Lex::String {
                    capture,
                    escape,
                    hex,
                    utf8,
                } => {
                    if *capture {
                        self.token.push(byte);
                    }
                    if *hex > 0 {
                        if !byte.is_ascii_hexdigit() {
                            return None;
                        }
                        *hex -= 1;
                    } else if *escape {
                        *escape = false;
                        match byte {
                            b'u' => *hex = 4,
                            b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {}
                            _ => return None,
                        }
                    } else if utf8.len != 0 || !byte.is_ascii() {
                        utf8.push(byte)?;
                    } else {
                        match byte {
                            b'"' => {
                                let value = if *capture {
                                    Some(serde_json::from_slice::<String>(&self.token).ok()?)
                                } else {
                                    None
                                };
                                self.lex = Lex::Start;
                                self.token.clear();
                                self.accept(Token::String(value))?;
                            }
                            b'\\' => *escape = true,
                            0..=0x1f => return None,
                            _ => {}
                        }
                    }
                    continue;
                }
                Lex::Atom if !matches!(byte, b' ' | b'\n' | b'\r' | b'\t' | b',' | b']' | b'}') => {
                    // Polars emits only booleans, null, and machine-sized numbers.
                    if self.token.len() == 64 {
                        return None;
                    }
                    self.token.push(byte);
                    continue;
                }
                Lex::Atom => self.finish_atom()?,
                Lex::Start => {}
            }
            match byte {
                b' ' | b'\n' | b'\r' | b'\t' => {}
                b'{' | b'}' | b'[' | b']' | b':' | b',' => self.accept(Token::Punctuation(byte))?,
                b'"' => {
                    let capture = match self.stack.last()? {
                        State::Key(slot, _) => !matches!(slot, Slot::Skip),
                        State::Value(slot) | State::ArrayItem(slot, _) => slot.needs_string(),
                        _ => false,
                    };
                    if capture {
                        self.token.push(byte);
                    }
                    self.lex = Lex::String {
                        capture,
                        escape: false,
                        hex: 0,
                        utf8: Utf8::default(),
                    };
                }
                b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                    self.token.push(byte);
                    self.lex = Lex::Atom;
                }
                _ => return None,
            }
        }
        Some(())
    }

    fn finish_atom(&mut self) -> Option<()> {
        // Validate one scalar token at a time. Array data never accumulates.
        if !matches!(self.token.as_slice(), b"true" | b"false" | b"null") {
            serde_json::from_slice::<serde_json::Number>(&self.token).ok()?;
        }
        self.token.clear();
        self.lex = Lex::Start;
        self.accept(Token::Atom)
    }

    fn accept(&mut self, token: Token) -> Option<()> {
        use State::*;
        use Token::{Punctuation, String};

        match (self.stack.pop()?, token) {
            (Value(slot), token) => self.value(slot, token)?,
            (Key(_, true), Punctuation(b'}')) => {}
            (Key(slot, _), String(key)) => {
                let value = self.field(slot, key.as_deref().unwrap_or_default())?;
                self.stack.extend([ObjectNext(slot), Colon(value)]);
            }
            (Colon(slot), Punctuation(b':')) => self.stack.push(Value(slot)),
            (ObjectNext(slot), Punctuation(b',')) => self.stack.push(Key(slot, false)),
            (ObjectNext(_), Punctuation(b'}')) => {}
            (ArrayItem(_, true), Punctuation(b']')) => {}
            (ArrayItem(slot, _), token) => {
                self.stack.push(ArrayNext(slot));
                self.value(slot, token)?;
            }
            (ArrayNext(slot), Punctuation(b',')) => self.stack.push(ArrayItem(slot, false)),
            (ArrayNext(_), Punctuation(b']')) => {}
            _ => return None,
        }
        Some(())
    }

    fn value(&mut self, slot: Slot, token: Token) -> Option<()> {
        use Slot::*;
        use Token::*;

        match token {
            Punctuation(b'{') => self.stack.push(State::Key(
                if matches!(
                    slot,
                    Plan | Node(_)
                        | DataFrame
                        | Options(_)
                        | Args(_)
                        | Scan(_)
                        | Sources(_)
                        | Path(_)
                        | ScanType(_)
                        | ScanArgs(_)
                        | RowIndex(_)
                ) {
                    slot
                } else {
                    Skip
                },
                true,
            )),
            Punctuation(b'[') if matches!(slot, FrameBytes) => {
                self.lex = Lex::FrameBytes(self::FrameBytes::First);
            }
            Punctuation(b'[') => self.stack.push(State::ArrayItem(
                match slot {
                    Plans => Plan,
                    Paths(id) => {
                        self.scans[id].paths = Some(Vec::new());
                        Path(id)
                    }
                    _ => Skip,
                },
                true,
            )),
            String(value) => match slot {
                ScanString(id, field) => match field {
                    ScanField::Path => self.scans[id].paths.as_mut()?.push(value?),
                    ScanField::RowIndex => self.scans[id].row_index = value,
                    ScanField::IncludeFilePaths => self.scans[id].include_file_paths = value,
                },
                How(id) => self.joins[id].how = value,
                Suffix(id) => self.joins[id].suffix = value,
                Validation(id) => {
                    self.joins[id].validation = Some(match value.as_deref()? {
                        "ManyToMany" => JoinValidation::ManyToMany,
                        "ManyToOne" => JoinValidation::ManyToOne,
                        "OneToMany" => JoinValidation::OneToMany,
                        "OneToOne" => JoinValidation::OneToOne,
                        _ => return None,
                    });
                }
                _ => {}
            },
            Atom => {}
            _ => return None,
        }
        Some(())
    }

    fn field(&mut self, slot: Slot, key: &str) -> Option<Slot> {
        use Slot::*;

        Some(match (slot, key) {
            (Plan, "PipeWithSchema") => return None, // The callback can replace or reorder inputs.
            (Plan, "DataFrameScan") if self.read_scans => DataFrame,
            (DataFrame, "df") => FrameBytes,
            (Plan, "Scan") if self.read_scans => {
                if self
                    .scans
                    .last()
                    .is_some_and(|scan| !scan.is_ipc || scan.paths.is_none())
                {
                    self.scans.pop();
                }
                let index = self.scans.len();
                self.scans.push(self::Scan::default());
                Scan(index)
            }
            (Scan(id), "sources") => Sources(id),
            (Sources(id), "Paths") => Paths(id),
            (Path(id), "inner") => ScanString(id, ScanField::Path),
            (Scan(id), "scan_type") => ScanType(id),
            (ScanType(id), "Ipc") => {
                self.scans[id].is_ipc = true;
                Skip
            }
            (Scan(id), "unified_scan_args") => ScanArgs(id),
            (ScanArgs(id), "row_index") => RowIndex(id),
            (RowIndex(id), "name") => ScanString(id, ScanField::RowIndex),
            (ScanArgs(id), "include_file_paths") => ScanString(id, ScanField::IncludeFilePaths),
            (Plan, "Join") if !self.read_scans => {
                let index = self.joins.len();
                // Reserve the parent before its children. Polars writes their options last.
                self.joins.push(Join::default());
                Node(Some(index))
            }
            (Plan, _) => Node(None),
            // Polars writes left before right and sequences inputs in traversal order.
            (Node(_), "dsl" | "input" | "input_left" | "input_right") => Plan,
            (Node(_), "inputs" | "contexts") => Plans,
            (Node(Some(id)), "options") => Options(id),
            (Options(id), "args") => Args(id),
            (Args(id), "how") => How(id),
            (Args(id), "suffix") => Suffix(id),
            (Args(id), "validation") => Validation(id),
            _ => Skip,
        })
    }

    fn finish(&mut self) -> Option<()> {
        if matches!(self.lex, Lex::Atom) {
            self.finish_atom()?;
        }
        (self.stack.is_empty() && matches!(self.lex, Lex::Start)).then_some(())
    }

    fn finish_joins(&mut self) -> Option<Vec<(JoinOptions, JoinValidation)>> {
        self.finish()?;
        mem::take(&mut self.joins)
            .into_iter()
            .filter(|join| matches!(join.how.as_deref(), Some("Left" | "Right")))
            .map(|join| {
                Some((
                    JoinOptions {
                        how: join.how?,
                        suffix: join.suffix?,
                    },
                    join.validation?,
                ))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_plan_extracts_join_options_across_writes() {
        let mut stream = Parser::default();
        for _ in 0..2_000 {
            stream.write(br#"{"Select":{"input":"#).unwrap();
        }
        let plan = br#"{"Join":{
            "input_left": {"DataFrameScan":{"df":[255,0,1,128]}},
            "input_right": {"Join":{
                "input_left": {"Scan":{}},
                "input_right": {"Scan":{}},
                "options":{"args":{"how":"Right","suffix":"_right","validation":"OneToMany"}}}},
            "options":{"args":{"how":"Left","suffix":"_\u2603\\\"","validation":"ManyToOne"}}}}"#;
        for byte in plan {
            stream.write(std::slice::from_ref(byte)).unwrap();
        }
        for _ in 0..2_000 {
            stream.write(b"}}").unwrap();
        }
        assert_eq!(
            stream.finish_joins().unwrap(),
            vec![
                (
                    JoinOptions {
                        how: "Left".into(),
                        suffix: "_☃\\\"".into()
                    },
                    JoinValidation::ManyToOne
                ),
                (
                    JoinOptions {
                        how: "Right".into(),
                        suffix: "_right".into()
                    },
                    JoinValidation::OneToMany
                ),
            ]
        );
    }

    #[test]
    fn ignored_strings_require_valid_utf8_across_writes() {
        for (text, valid) in [
            ("€🦀".as_bytes(), true),
            (b"\xff", false),
            (b"\xe2\x82", false),
            (b"\xc0\xaf", false),
            (b"\xed\xa0\x80", false),
            (b"\xf4\x90\x80\x80", false),
        ] {
            let mut stream = Parser::default();
            let result = br#"{"Join":{"input_left":{"Scan":{"ignored":""#
                .iter()
                .chain(text)
                .chain(br#""}},"options":{"args":{"how":"Left","suffix":"","validation":"ManyToOne"}}}}"#)
                .try_for_each(|byte| stream.write(std::slice::from_ref(byte)))
                .and_then(|()| stream.finish_joins());
            assert_eq!(result.is_some(), valid, "{text:?}");
        }
    }

    #[test]
    fn join_writer_enforces_total_byte_limit() {
        let mut writer = PlanWriter::default();
        let chunk = [b' '; 8 * 1024];
        for _ in 0..128 {
            assert_eq!(writer.write(&chunk).unwrap(), chunk.len());
        }
        assert!(writer.write(b" ").is_err());
        assert!(writer.take_joins().is_none());
    }

    #[test]
    fn ipc_writer_streams_frame_bytes_across_chunks() {
        for (bytes, valid) in [
            ("0, 255, 9", true),
            ("", true),
            ("0,", false),
            ("0 1", false),
            ("01", false),
            ("256", false),
        ] {
            let mut parser = Parser {
                read_scans: true,
                ..Parser::default()
            };
            let input = format!(r#"{{"DataFrameScan":{{"df":[{bytes}]}}}}"#);
            let result = input
                .as_bytes()
                .chunks(1)
                .try_for_each(|chunk| parser.write(chunk))
                .and_then(|()| parser.finish());
            assert_eq!(result.is_some(), valid, "{input}");
        }
    }

    #[test]
    fn invalid_and_unreliable_plans_are_rejected() {
        for input in [
            r#"{"DataFrameScan":{"df":[1,]}}"#,
            r#"{"DataFrameScan":{"df":[1e+]}}"#,
            r#"{"DataFrameScan":{"df":[1 2]}}"#,
            r#"{"DataFrameScan":{"df":[00]}}"#,
            r#"{"Scan":{"unknown":"bad\q"}}"#,
            r#"{"Scan": {}"#,
            r#"{"Scan":{}} {"Scan":{}}"#,
            r#"{"Join":{"options":{"args":{"how":"Left","suffix":"_right"}}}}"#,
            r#"{"PipeWithSchema":{"input":{"Scan":{}}}}"#,
        ] {
            let mut stream = Parser::default();
            assert!(stream
                .write(input.as_bytes())
                .and_then(|()| stream.finish_joins())
                .is_none());
        }
    }
}
