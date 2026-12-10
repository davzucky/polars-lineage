//! Stream join options or IPC paths from Polars' serialized DSL.

use polars_lineage_core::ir::JoinValidation;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::collections::BTreeSet;
use std::mem;

use super::{
    join_validation::{JoinOptions, SCAN_BYTE_BUDGET},
    scan::IpcScan,
};

const IPC_BYTE_BUDGET: usize = 1024 * 1024;

#[pyclass]
#[derive(Default)]
pub(super) struct PlanWriter {
    parser: Parser,
    failed: bool,
    bytes_seen: usize,
    buffer: Option<Vec<u8>>,
    byte_budget: Option<usize>,
    frame_bytes: Option<FrameBytes>,
    shape: bool,
    binary_shape: Option<PlanShape>,
}

#[pymethods]
impl PlanWriter {
    fn write(&mut self, data: &[u8]) -> PyResult<usize> {
        self.bytes_seen = self.bytes_seen.saturating_add(data.len());
        if self.failed || self.bytes_seen > self.budget() {
            self.failed = true;
            return Err(PyValueError::new_err(
                "Polars plan exceeds the serialization byte budget",
            ));
        }
        if self.shape {
            if let Err(error) = self.write_shape(data) {
                self.failed = true;
                return Err(error);
            }
            return Ok(data.len());
        }
        if let Some(buffer) = &mut self.buffer {
            buffer.extend_from_slice(data);
            return Ok(data.len());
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
    pub(super) fn buffered(ipc_recovery: bool) -> Self {
        Self {
            buffer: Some(Vec::new()),
            ..if ipc_recovery {
                Self::for_ipc()
            } else {
                Self::default()
            }
        }
    }

    pub(super) fn for_plan_shape(byte_budget: usize) -> Self {
        Self {
            buffer: Some(Vec::new()),
            byte_budget: Some(byte_budget),
            shape: true,
            ..Self::default()
        }
    }

    pub(super) fn for_shape_preflight(byte_budget: usize) -> Self {
        Self {
            buffer: Some(Vec::new()),
            byte_budget: Some(byte_budget),
            ..Self::default()
        }
    }

    fn write_shape(&mut self, data: &[u8]) -> PyResult<()> {
        let budget = self.budget();
        let buffer = self.buffer.as_mut().expect("plan shape has a buffer");
        for &byte in data {
            if let Some(frame) = &mut self.frame_bytes {
                match frame.push(byte) {
                    Some(true) => {
                        self.frame_bytes = None;
                        buffer.push(byte);
                    }
                    Some(false) => {}
                    None => return Err(PyValueError::new_err("invalid plan frame payload")),
                }
            } else {
                buffer.push(byte);
                // Polars writes the DataFrame as an array of IPC bytes.
                // The matcher only reads the surrounding operator and links.
                if byte == b'[' && buffer.ends_with(br#""df":["#) {
                    self.frame_bytes = Some(FrameBytes::First);
                }
            }
            if buffer.len() > budget {
                return Err(PyValueError::new_err(
                    "Polars plan shape exceeds the byte budget",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn rejected(&self) -> bool {
        self.failed
    }

    fn budget(&self) -> usize {
        self.byte_budget.unwrap_or(if self.parser.read_scans {
            IPC_BYTE_BUDGET
        } else {
            SCAN_BYTE_BUDGET
        })
    }

    pub(super) fn skips_frame_payloads(&self) -> bool {
        self.shape
    }

    pub(super) fn binary_fits_budget(&self, frame_scale: usize) -> bool {
        if self.failed {
            return false;
        }
        let binary = self.buffer.as_deref().unwrap_or_default();
        BinaryPlan::fits(binary, self.budget(), self.byte_budget.map(|_| frame_scale))
    }

    pub(super) fn sink_target_prefix(&self) -> Option<(String, Option<String>)> {
        if self.failed {
            return None;
        }
        BinaryPlan::sink_target_prefix(self.buffer.as_deref()?)
    }

    pub(super) fn buffered_json(&self) -> Option<serde_json::Value> {
        serde_json::from_slice(self.buffer.as_deref()?).ok()
    }

    pub(super) fn read_large_frame_shape(&mut self, binary: &Self) -> Option<bool> {
        let bytes = binary.buffer.as_deref()?;
        if self.shape && !BinaryPlan::fits(bytes, self.budget(), None) {
            // The compact plan fits, but expanding IPC frame bytes into JSON
            // would exceed the stream cap. Read just its plan table instead.
            self.binary_shape = Some(BinaryPlan::shape(bytes)?);
        }
        Some(self.binary_shape.is_some())
    }

    pub(super) fn plan_shape(&mut self) -> Option<PlanShape> {
        self.binary_shape
            .take()
            .or_else(|| PlanShape::parse(self.buffer.as_deref()?))
    }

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
        Some(mem::take(&mut self.parser.ipc_scans))
    }
}

// Child indices keep parsing and dropping deeply nested DSL independent of
// the call stack. The writer bounds the total bytes before parsing.
pub(super) struct PlanShape(Vec<ShapeValue>, usize);

enum ShapeValue {
    Object(std::collections::BTreeMap<String, usize>),
    Array(Vec<usize>),
    Scalar(serde_json::Value),
}

#[derive(Clone, Copy)]
pub(super) struct ShapeNode<'a>(&'a PlanShape, usize);

impl<'a> ShapeNode<'a> {
    pub(super) fn get(self, name: &str) -> Option<Self> {
        let ShapeValue::Object(fields) = &self.0 .0[self.1] else {
            return None;
        };
        Some(Self(self.0, *fields.get(name)?))
    }

    pub(super) fn variant(self) -> Option<(&'a str, Self)> {
        let ShapeValue::Object(fields) = &self.0 .0[self.1] else {
            return None;
        };
        let (name, &body) = fields.iter().next()?;
        (fields.len() == 1).then_some((name, Self(self.0, body)))
    }

    pub(super) fn items(self) -> Option<impl Iterator<Item = Self> + 'a> {
        let ShapeValue::Array(items) = &self.0 .0[self.1] else {
            return None;
        };
        Some(items.iter().map(move |&id| Self(self.0, id)))
    }

    pub(super) fn as_u64(self) -> Option<u64> {
        let ShapeValue::Scalar(value) = &self.0 .0[self.1] else {
            return None;
        };
        value.as_u64()
    }

    pub(super) fn as_str(self) -> Option<&'a str> {
        let ShapeValue::Scalar(value) = &self.0 .0[self.1] else {
            return None;
        };
        value.as_str()
    }

    pub(super) fn is_null(self) -> bool {
        matches!(
            &self.0 .0[self.1],
            ShapeValue::Scalar(serde_json::Value::Null)
        )
    }
}

impl PlanShape {
    pub(super) fn root(&self) -> ShapeNode<'_> {
        ShapeNode(self, self.1)
    }

    pub(super) fn parse(mut bytes: &[u8]) -> Option<Self> {
        enum State {
            Value,
            Key(usize, bool),
            Item(usize, bool),
            Next(usize, u8),
        }
        use State::*;

        let mut nodes = Vec::new();
        let mut stack = vec![Value];
        while let Some(state) = stack.pop() {
            bytes = trim_start(bytes);
            let (&first, rest) = bytes.split_first()?;
            let id = nodes.len();
            match state {
                Value => {
                    let value = match first {
                        b'{' => {
                            stack.push(Key(id, true));
                            bytes = rest;
                            ShapeValue::Object(Default::default())
                        }
                        b'[' => {
                            stack.push(Item(id, true));
                            bytes = rest;
                            ShapeValue::Array(Vec::new())
                        }
                        b'"' => ShapeValue::Scalar(read_string(&mut bytes)?.into()),
                        b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                            let end = bytes
                                .iter()
                                .position(|&b| {
                                    json_whitespace(b) || matches!(b, b',' | b']' | b'}')
                                })
                                .unwrap_or(bytes.len());
                            let (token, rest) = bytes.split_at(end);
                            bytes = rest;
                            ShapeValue::Scalar(serde_json::from_slice(token).ok()?)
                        }
                        _ => return None,
                    };
                    nodes.push(value);
                }
                Key(_, true) if first == b'}' => bytes = rest,
                Item(_, true) if first == b']' => bytes = rest,
                Key(parent, _) => {
                    if first != b'"' {
                        return None;
                    }
                    let key = read_string(&mut bytes)?;
                    bytes = trim_start(bytes).strip_prefix(b":")?;
                    let ShapeValue::Object(fields) = &mut nodes[parent] else {
                        unreachable!()
                    };
                    if fields.insert(key, id).is_some() {
                        return None;
                    }
                    stack.extend([Next(parent, b'}'), Value]);
                }
                Item(parent, _) => {
                    let ShapeValue::Array(items) = &mut nodes[parent] else {
                        unreachable!()
                    };
                    items.push(id);
                    stack.extend([Next(parent, b']'), Value]);
                }
                Next(_, end) if first == end => bytes = rest,
                Next(parent, end) if first == b',' => {
                    bytes = rest;
                    stack.push(if end == b'}' {
                        Key(parent, false)
                    } else {
                        Item(parent, false)
                    });
                }
                Next(..) => return None,
            }
        }
        trim_start(bytes).is_empty().then_some(Self(nodes, 0))
    }
}

fn json_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\n' | b'\r' | b'\t')
}

fn trim_start(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|&byte| !json_whitespace(byte))
        .unwrap_or(bytes.len());
    &bytes[start..]
}

fn read_string(bytes: &mut &[u8]) -> Option<String> {
    let mut strings = serde_json::Deserializer::from_slice(bytes).into_iter::<String>();
    let value = strings.next()?.ok()?;
    *bytes = &bytes[strings.byte_offset()..];
    Some(value)
}

// Polars 2.1/2.2 store the binary DSL as MessagePack tables. JSON expands
// each plan and frame reference in place, including repeated cache references.
struct BinaryPlan<'a> {
    remaining: &'a [u8],
    frames: Vec<usize>,
    plans: Vec<usize>,
}

impl<'a> BinaryPlan<'a> {
    fn fits(binary: &'a [u8], budget: usize, frame_scale: Option<usize>) -> bool {
        Self::estimate(binary, budget, frame_scale).is_some_and(|size| size <= budget)
    }

    fn new(binary: &'a [u8]) -> Option<(Self, usize)> {
        let remaining = binary.strip_prefix(b"DSL_VERSION\x18\x00\x00\x00")?;
        let (version, remaining) = remaining.split_at_checked(64)?;
        if !version.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        let mut plan = Self {
            remaining,
            frames: Vec::new(),
            plans: Vec::new(),
        };
        plan.read(b"\x83\xa4root")?;
        let root = plan.reference()?;
        plan.read(b"\xaadataframes")?;
        Some((plan, root))
    }

    fn estimate(binary: &'a [u8], budget: usize, frame_scale: Option<usize>) -> Option<usize> {
        let (mut plan, root) = Self::new(binary)?;
        let frames = plan.container_len(false)?;
        for _ in 0..frames {
            let before = plan.remaining.len();
            let size = plan.slot_size(frame_scale.map_or(budget, |_| usize::MAX))?;
            // Charge every occurrence. For shape matching the writer skips
            // IPC arrays when only the compact plan shape is needed.
            // Metadata recovery charges the fully expanded frame bytes.
            let compact = before - plan.remaining.len();
            plan.frames
                .push(frame_scale.map_or(size, |scale| compact.saturating_mul(scale)));
        }
        plan.read(b"\xa9dsl_plans")?;
        let plans = plan.container_len(false)?;
        for _ in 0..plans {
            let size = plan.slot_size(budget)?;
            plan.plans.push(size);
        }
        if !plan.remaining.is_empty() {
            return None;
        }
        plan.plans.get(root).copied()
    }

    // Polars writes the sink target before its Python credential or path
    // provider. Only accept a target at the declared root plan table slot.
    fn sink_target_prefix(binary: &'a [u8]) -> Option<(String, Option<String>)> {
        let (mut plan, root) = Self::new(binary)?;
        for _ in 0..plan.container_len(false)? {
            plan.slot_size(usize::MAX)?;
            plan.frames.push(0);
        }
        plan.read(b"\xa9dsl_plans")?;
        if root >= plan.container_len(false)? {
            return None;
        }
        for _ in 0..root {
            plan.slot_size(usize::MAX)?;
            plan.plans.push(0);
        }
        plan.read(b"\x82\xa5value\x81\xa4Sink\x82\xa5input")?;
        if plan.reference()? >= root {
            return None;
        }
        plan.read(b"\xa7payload\x81")?;
        let file = if plan.read(b"\xa4File").is_some() {
            true
        } else {
            plan.read(b"\xabPartitioned")?;
            false
        };
        plan.container_len(true)?;
        plan.read(if file {
            b"\xa6target"
        } else {
            b"\xa9base_path"
        })?;
        if plan.remaining.starts_with(b"\x81") {
            plan.read(b"\x81\xa5inner")?;
        }
        let marker = plan.byte()?;
        let target = std::str::from_utf8(plan.string(marker)?).ok()?.to_owned();
        let format = (|| {
            plan.read(b"\xabfile_format")?;
            if plan.remaining.starts_with(b"\x81") {
                plan.byte()?;
            }
            let marker = plan.byte()?;
            Some(
                std::str::from_utf8(plan.string(marker)?)
                    .ok()?
                    .to_ascii_lowercase(),
            )
        })();
        Some((target, format))
    }

    fn shape(binary: &'a [u8]) -> Option<PlanShape> {
        let (mut plan, root) = Self::new(binary)?;
        for _ in 0..plan.container_len(false)? {
            plan.slot_size(usize::MAX)?;
            plan.frames.push(0);
        }
        plan.read(b"\xa9dsl_plans")?;
        let mut nodes = Vec::new();
        for _ in 0..plan.container_len(false)? {
            plan.read(b"\x82\xa5value")?;
            let node = plan.shape_node(&mut nodes, 0)?;
            plan.skip_version()?;
            plan.plans.push(node);
        }
        Some(PlanShape(nodes, *plan.plans.get(root)?))
    }

    // Only follow plan links and metadata used by the zero-slice matcher.
    // References point into earlier slots. Shared inputs stay shared.
    fn shape_node(&mut self, nodes: &mut Vec<ShapeValue>, depth: usize) -> Option<usize> {
        if depth > 64 {
            return None;
        }
        if self.remaining.starts_with(b"\x82\xa3idx") {
            let index = self.reference()?;
            return self.plans.get(index).copied();
        }
        let marker = self.byte()?;
        let node = match marker {
            0x80..=0x8f | 0xde..=0xdf => {
                let count = self.collection_size(marker, true)?;
                let mut fields = std::collections::BTreeMap::new();
                for _ in 0..count {
                    let marker = self.byte()?;
                    let key = std::str::from_utf8(self.string(marker)?).ok()?;
                    if key == "NonEqui" {
                        // The matcher only needs to know whether a predicate exists.
                        let is_null = self.remaining.first() == Some(&0xc0);
                        self.value_size(usize::MAX)?;
                        fields.insert(key.to_owned(), nodes.len());
                        nodes.push(ShapeValue::Scalar(if is_null {
                            serde_json::Value::Null
                        } else {
                            true.into()
                        }));
                    } else if key != "df"
                        && (count == 1
                            || matches!(
                                key,
                                "dsl"
                                    | "input"
                                    | "idxs"
                                    | "inputs"
                                    | "input_left"
                                    | "input_right"
                                    | "condition"
                                    | "query"
                                    | "slice"
                                    | "len"
                            ))
                    {
                        fields.insert(key.to_owned(), self.shape_node(nodes, depth + 1)?);
                    } else if key == "df" {
                        self.reference()?;
                    } else {
                        self.value_size(usize::MAX)?;
                    }
                }
                ShapeValue::Object(fields)
            }
            0x90..=0x9f | 0xdc..=0xdd => {
                let mut items = Vec::new();
                for _ in 0..self.collection_size(marker, false)? {
                    items.push(self.shape_node(nodes, depth + 1)?);
                }
                ShapeValue::Array(items)
            }
            0xa0..=0xbf | 0xd9..=0xdb => {
                ShapeValue::Scalar(std::str::from_utf8(self.string(marker)?).ok()?.into())
            }
            0xc0 => ShapeValue::Scalar(serde_json::Value::Null),
            _ => ShapeValue::Scalar(self.unsigned(marker)?.into()),
        };
        nodes.push(node);
        Some(nodes.len() - 1)
    }

    fn read(&mut self, prefix: &[u8]) -> Option<()> {
        self.remaining = self.remaining.strip_prefix(prefix)?;
        Some(())
    }

    fn take(&mut self, count: usize) -> Option<&'a [u8]> {
        let (value, remaining) = self.remaining.split_at_checked(count)?;
        self.remaining = remaining;
        Some(value)
    }

    fn byte(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn integer(&mut self, bytes: usize) -> Option<u64> {
        Some(
            self.take(bytes)?
                .iter()
                .fold(0, |n, &byte| n << 8 | u64::from(byte)),
        )
    }

    fn unsigned(&mut self, marker: u8) -> Option<u64> {
        match marker {
            0x00..=0x7f => Some(marker.into()),
            0xcc..=0xcf => self.integer(1 << (marker - 0xcc)),
            _ => None,
        }
    }

    fn reference(&mut self) -> Option<usize> {
        self.read(b"\x82\xa3idx")?;
        let marker = self.byte()?;
        let index = usize::try_from(self.unsigned(marker)?).ok()?;
        self.skip_version()?;
        Some(index)
    }

    fn skip_version(&mut self) -> Option<()> {
        self.read(b"\xa7version")?;
        let marker = self.byte()?;
        self.unsigned(marker)?;
        Some(())
    }

    fn container_len(&mut self, map: bool) -> Option<usize> {
        let marker = self.byte()?;
        self.collection_size(marker, map)
    }

    fn collection_size(&mut self, marker: u8, map: bool) -> Option<usize> {
        match (marker, map) {
            (0x80..=0x8f, true) | (0x90..=0x9f, false) => Some(usize::from(marker & 0xf)),
            (0xdc, false) | (0xde, true) => Some(self.integer(2)? as usize),
            (0xdd, false) | (0xdf, true) => Some(self.integer(4)? as usize),
            _ => None,
        }
    }

    fn string(&mut self, marker: u8) -> Option<&'a [u8]> {
        let len = match marker {
            0xa0..=0xbf => usize::from(marker & 0x1f),
            0xd9..=0xdb => self.integer(1 << (marker - 0xd9))? as usize,
            _ => return None,
        };
        self.take(len)
    }

    fn slot_size(&mut self, limit: usize) -> Option<usize> {
        self.read(b"\x82\xa5value")?;
        let size = self.value_size(limit)?;
        self.read(b"\xa7version")?;
        let marker = self.byte()?;
        self.unsigned(marker)?;
        Some(size)
    }

    fn value_size(&mut self, limit: usize) -> Option<usize> {
        // Each entry tracks unconsumed elements or key-value pairs.
        let mut pending = vec![(1usize, false)];
        let mut size = 0usize;
        while let Some((count, map)) = pending.last_mut() {
            if *count == 0 {
                pending.pop();
                continue;
            }
            *count -= 1;
            let is_frame = if *map {
                let marker = self.byte()?;
                let key = self.string(marker)?;
                size += json_string_size(key) + 1;
                key == b"df"
            } else {
                false
            };
            if self.remaining.starts_with(b"\x82\xa3idx") {
                let index = self.reference()?;
                let table = if is_frame { &self.frames } else { &self.plans };
                // Reserve enough for a literal map if this is not a table reference.
                size = size.saturating_add((*table.get(index)?).max(59));
            } else {
                let marker = self.byte()?;
                match marker {
                    0x80..=0x9f | 0xdc..=0xdf => {
                        let map = matches!(marker, 0x80..=0x8f | 0xde..=0xdf);
                        let count = self.collection_size(marker, map)?;
                        if count > self.remaining.len() {
                            return None;
                        }
                        size += 2 + count.saturating_sub(1);
                        pending.push((count, map));
                    }
                    0xa0..=0xbf | 0xd9..=0xdb => {
                        let bytes = self.string(marker)?;
                        size += json_string_size(bytes);
                    }
                    0xc4..=0xc6 => {
                        let len = self.integer(1 << (marker - 0xc4))? as usize;
                        let bytes = self.take(len)?;
                        let digits: usize =
                            bytes.iter().map(|&byte| decimal_digits(byte.into())).sum();
                        // UUIDs and 128-bit integers can use a string or number
                        // in JSON. Other binary payloads use a byte array.
                        let array = digits + len.saturating_sub(1) + 2;
                        size += if len == 16 { array.max(40) } else { array };
                    }
                    0xca | 0xcb => {
                        self.take(if marker == 0xca { 4 } else { 8 })?;
                        size += 32;
                    }
                    0x00..=0x7f | 0xcc..=0xcf => {
                        size += decimal_digits(self.unsigned(marker)?);
                    }
                    0xd0..=0xd3 => {
                        let bytes = 1 << (marker - 0xd0);
                        let shift = 64 - bytes * 8;
                        let signed = ((self.integer(bytes)? << shift) as i64) >> shift;
                        size += decimal_digits(signed.unsigned_abs()) + usize::from(signed < 0);
                    }
                    0xe0..=0xff => {
                        size += decimal_digits(i64::from(marker as i8).unsigned_abs()) + 1;
                    }
                    0xc0 | 0xc3 => size += 4,
                    0xc2 => size += 5,
                    _ => return None,
                }
            }
            if size > limit {
                return None;
            }
        }
        Some(size)
    }
}

fn json_string_size(bytes: &[u8]) -> usize {
    2 + bytes
        .iter()
        .map(|byte| match byte {
            b'"' | b'\\' | 8 | 9 | 10 | 12 | 13 => 2,
            0..=31 => 6,
            _ => 1,
        })
        .sum::<usize>()
}

fn decimal_digits(value: u64) -> usize {
    value
        .checked_ilog10()
        .map_or(1, |digits| digits as usize + 1)
}

#[derive(Clone, Copy)]
enum Slot {
    Skip,
    Plan,
    Plans,
    Cache,
    CacheId,
    Node(Option<usize>),
    DataFrame,
    FrameBytes,
    Options(usize),
    Args(usize),
    How(usize),
    Suffix(usize),
    Validation(usize),
    Scan,
    Sources,
    Paths,
    Path,
    ScanType,
    ScanArgs,
    RowIndex,
    Glob,
    HiveOptions,
    HiveEnabled,
    ScanString(ScanField),
}

impl Slot {
    fn needs_string(self) -> bool {
        matches!(
            self,
            Self::How(_)
                | Self::Suffix(_)
                | Self::Validation(_)
                | Self::ScanString(_)
                | Self::CacheId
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
    Atom(Option<bool>),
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
    glob: Option<bool>,
    hive_enabled: Option<bool>,
}

struct Parser {
    // Each entry is the next grammar state after finishing a nested value.
    stack: Vec<State>,
    joins: Vec<Join>,
    read_scans: bool,
    scan: Scan,
    ipc_scans: Vec<IpcScan>,
    cache_scopes: Vec<(usize, Option<String>)>,
    caches: BTreeSet<String>,
    lex: Lex,
    token: Vec<u8>,
}

impl Default for Parser {
    fn default() -> Self {
        Self {
            stack: vec![State::Value(Slot::Plan)],
            joins: Vec::new(),
            read_scans: false,
            scan: Scan::default(),
            ipc_scans: Vec::new(),
            cache_scopes: Vec::new(),
            caches: BTreeSet::new(),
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
        let boolean = match self.token.as_slice() {
            b"true" => Some(true),
            b"false" => Some(false),
            _ => None,
        };
        self.token.clear();
        self.lex = Lex::Start;
        self.accept(Token::Atom(boolean))
    }

    fn accept(&mut self, token: Token) -> Option<()> {
        use State::*;
        use Token::{Punctuation, String};

        match (self.stack.pop()?, token) {
            (Value(slot), token) => self.value(slot, token)?,
            (Key(slot, true) | ObjectNext(slot), Punctuation(b'}')) => self.end_object(slot),
            (Key(slot, _), String(key)) => {
                let value = self.field(slot, key.as_deref().unwrap_or_default())?;
                self.stack.extend([ObjectNext(slot), Colon(value)]);
            }
            (Colon(slot), Punctuation(b':')) => self.stack.push(Value(slot)),
            (ObjectNext(slot), Punctuation(b',')) => self.stack.push(Key(slot, false)),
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

    fn end_object(&mut self, slot: Slot) {
        match slot {
            Slot::Scan => {
                let scan = mem::take(&mut self.scan);
                if let Some(paths) = scan.paths.filter(|paths| scan.is_ipc && !paths.is_empty()) {
                    self.ipc_scans.push(IpcScan {
                        paths,
                        row_index: scan.row_index,
                        include_file_paths: scan.include_file_paths,
                        hive_enabled: scan.hive_enabled,
                        hive_columns: Vec::new(),
                        glob: scan.glob.unwrap_or(true),
                    });
                }
            }
            Slot::Cache => {
                // The DSL repeats cached inputs. The IR display renders each cache once.
                if let Some((start, Some(id))) = self.cache_scopes.pop() {
                    if !self.caches.insert(id) {
                        self.ipc_scans.truncate(start);
                    }
                }
            }
            _ => {}
        }
    }

    fn value(&mut self, slot: Slot, token: Token) -> Option<()> {
        use Slot::*;
        use Token::*;

        match token {
            Punctuation(b'{') => {
                let slot = match slot {
                    Plan | Node(_) | DataFrame | Options(_) | Args(_) | Scan | Sources | Path
                    | ScanType | ScanArgs | HiveOptions | RowIndex | Cache => slot,
                    _ => Skip,
                };
                self.stack.push(State::Key(slot, true));
            }
            Punctuation(b'[') if matches!(slot, FrameBytes) => {
                self.lex = Lex::FrameBytes(self::FrameBytes::First);
            }
            Punctuation(b'[') => self.stack.push(State::ArrayItem(
                match slot {
                    Plans => Plan,
                    Paths => {
                        self.scan.paths = Some(Vec::new());
                        Path
                    }
                    _ => Skip,
                },
                true,
            )),
            String(value) => match slot {
                ScanString(field) => match field {
                    ScanField::Path => self.scan.paths.as_mut()?.push(value?),
                    ScanField::RowIndex => self.scan.row_index = value,
                    ScanField::IncludeFilePaths => self.scan.include_file_paths = value,
                },
                CacheId => self.cache_scopes.last_mut()?.1 = value,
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
            Atom(enabled) if matches!(slot, HiveEnabled) => self.scan.hive_enabled = enabled,
            Atom(glob) if matches!(slot, Glob) => self.scan.glob = Some(glob?),
            Atom(_) => {}
            _ => return None,
        }
        Some(())
    }

    fn field(&mut self, slot: Slot, key: &str) -> Option<Slot> {
        use Slot::*;

        Some(match (slot, key) {
            (Plan, "PipeWithSchema") => return None, // The callback can replace or reorder inputs.
            (Plan, "DataFrameScan") => DataFrame,
            (Plan, "Scan") if self.read_scans => Scan,
            (Plan, "Cache") if self.read_scans => {
                self.cache_scopes.push((self.ipc_scans.len(), None));
                Cache
            }
            (Cache, "input") => Plan,
            (Cache, "id") => CacheId,
            (DataFrame, "df") => FrameBytes,
            (Scan, "sources") => Sources,
            (Sources, "Paths") => Paths,
            (Path, "inner") => ScanString(ScanField::Path),
            (Scan, "scan_type") => ScanType,
            (ScanType, "Ipc") => {
                self.scan.is_ipc = true;
                Skip
            }
            (Scan, "unified_scan_args") => ScanArgs,
            (ScanArgs, "row_index") => RowIndex,
            (ScanArgs, "hive_options") => HiveOptions,
            (HiveOptions, "enabled") => HiveEnabled,
            (ScanArgs, "glob") => Glob,
            (RowIndex, "name") => ScanString(ScanField::RowIndex),
            (ScanArgs, "include_file_paths") => ScanString(ScanField::IncludeFilePaths),
            (Plan, "Join") if !self.read_scans => {
                let index = self.joins.len();
                // Reserve the parent before its children. Polars writes their options last.
                self.joins.push(Join::default());
                Node(Some(index))
            }
            (Plan, _) => Node(None),
            // Polars writes left before right and sequences inputs in traversal order.
            (Node(_), "dsl" | "input" | "idxs" | "input_left" | "input_right") => Plan,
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
    fn plan_shape_reads_and_drops_deeply_nested_operators() {
        let mut writer = PlanWriter::for_plan_shape(512 * 1024);
        for _ in 0..20_000 {
            writer.write(br#"{"input":"#).unwrap();
        }
        writer.write(br#"{"label":"[not a \"node\"]"}"#).unwrap();
        writer.write(&[b'}'; 20_000]).unwrap();
        let shape = writer.plan_shape().unwrap();
        let mut node = shape.root();
        for _ in 0..20_000 {
            node = node.get("input").unwrap();
        }
        assert_eq!(
            node.get("label").and_then(ShapeNode::as_str),
            Some("[not a \"node\"]")
        );
    }

    #[test]
    fn plan_shape_rejects_invalid_json() {
        for json in [
            "[[]",
            "[[],]",
            "{}",
            "{\"a\":1,}",
            "0 1",
            "false0",
            "[01]",
            "{\"a\":1 \"b\":2}",
        ] {
            assert_eq!(
                PlanShape::parse(json.as_bytes()).is_some(),
                json == "{}",
                "{json}"
            );
        }
    }

    #[test]
    fn folded_shape_budget_counts_shared_plans_and_scan_buffers() {
        fn reference(index: u8) -> Vec<u8> {
            [b"\x82\xa3idx".as_slice(), &[index], b"\xa7version\x01"].concat()
        }

        fn slot(value: &[u8]) -> Vec<u8> {
            [b"\x82\xa5value", value, b"\xa7version\x01"].concat()
        }

        fn plan(root: u8) -> Vec<u8> {
            [
                b"DSL_VERSION\x18\x00\x00\x00".as_slice(),
                &[b'e'; 64],
                b"\x83\xa4root",
                &reference(root),
                b"\xaadataframes\x90\xa9dsl_plans",
                &[0x90 + root + 1],
            ]
            .concat()
        }

        let budget = 1024;
        let mut shared = plan(8);
        shared.extend(slot(b"\x81\xa4Scan\x80"));
        for id in 0..8 {
            let child = reference(id);
            shared.extend(slot(
                &[
                    b"\x81\xa5Union\x81\xa6inputs\x92",
                    child.as_slice(),
                    child.as_slice(),
                ]
                .concat(),
            ));
        }
        let mut writer = PlanWriter::for_shape_preflight(budget);
        writer.write(&shared).unwrap();
        assert!(!writer.binary_fits_budget(1));
        assert!(BinaryPlan::fits(&shared, 32 * 1024, Some(1)));

        let mut scan = plan(0);
        scan.extend(slot(
            &[
                b"\x81\xa4Scan\x81\xa7Buffers\x91\xc5\x01\x90",
                &[255; 400][..],
            ]
            .concat(),
        ));
        let mut writer = PlanWriter::for_shape_preflight(budget);
        writer.write(&scan).unwrap();
        assert!(!writer.binary_fits_budget(1));
        assert!(BinaryPlan::fits(&scan, 2048, Some(1)));
        assert!(!BinaryPlan::fits(&scan[..scan.len() - 1], 2048, Some(1)));

        let mut frame = plan(0);
        let header = b"\xaadataframes\x90\xa9dsl_plans\x91";
        frame.truncate(frame.len() - header.len());
        frame.extend(b"\xaadataframes\x91");
        frame.extend(slot(&[b"\xc5\x01\x90".as_slice(), &[255; 400]].concat()));
        frame.extend(b"\xa9dsl_plans\x91");
        frame.extend(slot(
            &[b"\x81\xadDataFrameScan\x81\xa2df".as_slice(), &reference(0)].concat(),
        ));
        assert!(BinaryPlan::fits(&frame, budget, Some(1)));
        assert!(!BinaryPlan::fits(&frame, budget, Some(4)));
        assert!(BinaryPlan::fits(&frame, 2048, Some(4)));
        let mut binary = PlanWriter::for_shape_preflight(budget);
        binary.write(&frame).unwrap();
        let mut writer = PlanWriter::for_plan_shape(budget);
        assert_eq!(writer.read_large_frame_shape(&binary), Some(true));
        let shape = writer.plan_shape().unwrap();
        assert_eq!(shape.root().variant().unwrap().0, "DataFrameScan");
    }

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
    fn plan_writers_enforce_total_byte_limit() {
        let chunk = [b' '; 8 * 1024];
        for (mut writer, budget) in [
            (PlanWriter::default(), SCAN_BYTE_BUDGET),
            (PlanWriter::for_ipc(), IPC_BYTE_BUDGET),
            (
                PlanWriter::for_shape_preflight(SCAN_BYTE_BUDGET),
                SCAN_BYTE_BUDGET,
            ),
            (
                PlanWriter::for_plan_shape(super::super::preflight::DSL_BYTE_BUDGET),
                super::super::preflight::DSL_BYTE_BUDGET,
            ),
        ] {
            for _ in 0..budget / chunk.len() {
                assert_eq!(writer.write(&chunk).unwrap(), chunk.len());
            }
            assert!(writer.write(b" ").is_err());
            assert!(writer.write(b"").is_err());
            assert!(writer.buffer.as_ref().is_none_or(|buf| buf.len() <= budget));
            assert!(writer.take_joins().is_none());
            assert!(writer.take_ipc_scans().is_none());
        }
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
    fn ipc_writer_collects_each_cache_once() {
        let mut writer = PlanWriter::for_ipc();
        let cached = r#"{"Cache":{"input":{"Scan":{"sources":{"Paths":[{"inner":"cached.ipc"}]},
            "scan_type":{"Ipc":{}}}},"id":"cache-id"}}"#;
        let plan = format!(
            r#"{{"Union":{{"inputs":[{cached},{cached},
            {{"Scan":{{"sources":{{"Paths":[{{"inner":"sibling.ipc"}}]}},"scan_type":{{"Ipc":{{}}}}}}}}]}}}}"#
        );
        for chunk in plan.as_bytes().chunks(13) {
            writer.write(chunk).unwrap();
        }
        let scans = writer.take_ipc_scans().unwrap();
        assert_eq!(scans.len(), 2);
        assert_eq!(scans[0].paths, ["cached.ipc"]);
        assert_eq!(scans[1].paths, ["sibling.ipc"]);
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
