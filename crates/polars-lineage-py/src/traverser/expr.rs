use std::collections::{BTreeMap, BTreeSet};

use polars_lineage_core::ir::{StableSortOptions, WindowOrderOptions};
use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyList, PyString, PyTuple};

use super::{
    attr, item, kind, plan_json::PlanWriter, string, visitor_result, ExplainScope, ExprId,
    ExprNode, FieldSchema, FunctionHeight, NamedExpr, NodeId, Object, SourceTag, Walker,
};
use pyo3::prelude::*;
use serde_json::Value;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum RowEncodingKey {
    Column(String),
    NegatedColumn(String),
}

type DisplayToken = (String, String);
type DisplayContext<'a> = (&'a BTreeMap<u128, SourceTag>, &'a [DisplayToken]);

pub(super) type RowEncodingOrders = BTreeMap<Vec<RowEncodingKey>, Option<WindowOrderOptions>>;

impl RowEncodingKey {
    fn from_display(display: &str) -> Option<Self> {
        if let Some(column) = display.trim().strip_suffix(".negate()") {
            displayed_column(column).map(Self::NegatedColumn)
        } else {
            displayed_column(display).map(Self::Column)
        }
    }

    fn from_serialized(value: &Value) -> Option<Self> {
        if let Some(column) = value.get("Column").and_then(Value::as_str) {
            return Some(Self::Column(column.to_owned()));
        }
        let function = value.get("Function")?;
        if function.get("function")?.as_str()? != "Negate" {
            return None;
        }
        let [column] = function.get("input")?.as_array()?.as_slice() else {
            return None;
        };
        Some(Self::NegatedColumn(
            column.get("Column")?.as_str()?.to_owned(),
        ))
    }

    fn column(&self) -> &str {
        match self {
            Self::Column(name) | Self::NegatedColumn(name) => name,
        }
    }
}

impl<'py> Walker<'_, 'py> {
    pub(super) fn named_exprs(
        &mut self,
        exprs: &Object<'py>,
        scope: &[FieldSchema],
    ) -> PyResult<Vec<NamedExpr>> {
        exprs
            .try_iter()?
            .map(|expr| self.named_expr(&expr?, scope))
            .collect()
    }

    pub(super) fn optional_expr(
        &mut self,
        node: &Object<'py>,
        name: &str,
        scope: &[FieldSchema],
    ) -> PyResult<Option<NamedExpr>> {
        super::opt_attr::<Object<'py>>(node, name)?
            .map(|expr| self.named_expr(&expr, scope))
            .transpose()
    }

    pub(super) fn column(&mut self, name: String) -> NamedExpr {
        self.insert_expr(name.clone(), ExprNode::Column(name))
    }

    pub(super) fn transformation(
        &mut self,
        output_name: String,
        name: String,
        args: Vec<ExprId>,
    ) -> NamedExpr {
        self.insert_expr(
            output_name,
            ExprNode::Function {
                options: None,
                name,
                args,
                height: FunctionHeight::Elementwise,
            },
        )
    }

    fn insert_expr(&mut self, output_name: String, node: ExprNode) -> NamedExpr {
        let expr = self.exprs.len();
        self.exprs.insert(expr, node);
        NamedExpr { output_name, expr }
    }

    pub(super) fn named_expr(
        &mut self,
        expr: &Object<'py>,
        scope: &[FieldSchema],
    ) -> PyResult<NamedExpr> {
        self.expression(attr(expr, "node")?, attr(expr, "output_name")?, scope)
    }

    pub(super) fn expression(
        &mut self,
        raw: ExprId,
        output_name: String,
        scope: &[FieldSchema],
    ) -> PyResult<NamedExpr> {
        // Opaque expressions recover columns in the current output's scope.
        // Use a fresh ID map for each named expression to keep that context local.
        let root = self.exprs.len();
        let mut ids = BTreeMap::from([((raw, None), root)]);
        let mut stack = vec![(raw, None)];
        let mut next = root + 1;
        let mut opaque: BTreeMap<String, Vec<ExprId>> = BTreeMap::new();
        let mut windows = Vec::new();
        let mut eval_dtypes: BTreeMap<(ExprId, Option<usize>), Object<'py>> = BTreeMap::new();
        let mut as_struct_names: BTreeMap<(ExprId, Option<usize>), Vec<String>> = BTreeMap::new();
        let mut struct_envs: Vec<BTreeMap<String, Object<'py>>> = Vec::new();
        while let Some((raw, env)) = stack.pop() {
            let current_id = ids[&(raw, env)];
            let mut children = Vec::new();
            let mut node = match visitor_result(
                self.nt.call_method1("view_expression", (raw,)),
                self.nt.py(),
            )? {
                Ok(value) => match read_expr(&value)? {
                    Some(node) => node,
                    None => {
                        opaque.entry(kind(&value)?).or_default().push(current_id);
                        continue;
                    }
                },
                Err(error) => {
                    let description = error.value(self.nt.py()).str()?.to_str()?.to_owned();
                    if description == "field" {
                        if let Some(name) = self.field_name(raw)? {
                            self.exprs.insert(current_id, ExprNode::Field(name));
                            continue;
                        }
                    }
                    opaque.entry(description).or_default().push(current_id);
                    continue;
                }
            };
            let mut child_env = env;
            if let ExprNode::StructEval {
                expr: receiver,
                evaluation,
                with_fields,
            } = &node
            {
                if self.struct_eval_has_unresolved_field(evaluation)? {
                    self.recover_struct_eval_fields(*receiver, evaluation, *with_fields)?;
                }
                let output_dtype =
                    self.scoped_expression_dtype(raw, env, scope, &eval_dtypes, &struct_envs)?;
                let mut receiver_fields = self
                    .scoped_expression_dtype(*receiver, env, scope, &eval_dtypes, &struct_envs)?
                    .map(|dtype| struct_field_map(&dtype))
                    .transpose()?
                    .flatten();
                if receiver_fields.is_none() {
                    receiver_fields = self.inferred_struct_field_dtypes(
                        *receiver,
                        env,
                        scope,
                        &eval_dtypes,
                        &struct_envs,
                        0,
                    )?;
                }
                if *with_fields {
                    if let Some(dtype) = &output_dtype {
                        if let Some((as_struct_raw, args)) = self.as_struct_receiver(*receiver)? {
                            let eval_names: BTreeSet<&str> = evaluation
                                .iter()
                                .map(|item| item.output_name.as_str())
                                .collect();
                            if let Some(names) =
                                with_fields_receiver_names(dtype, args.len(), &eval_names)?
                            {
                                if receiver_fields.is_none() {
                                    let mut map = BTreeMap::new();
                                    for (name, &arg) in names.iter().zip(&args) {
                                        if let Some(arg_dtype) = self.scoped_expression_dtype(
                                            arg,
                                            env,
                                            scope,
                                            &eval_dtypes,
                                            &struct_envs,
                                        )? {
                                            map.insert(name.clone(), arg_dtype);
                                        }
                                    }
                                    if !map.is_empty() {
                                        receiver_fields = Some(map);
                                    }
                                }
                                as_struct_names.entry((as_struct_raw, env)).or_insert(names);
                            }
                        }
                    }
                }
                let output_fields = output_dtype
                    .as_ref()
                    .map(struct_field_map)
                    .transpose()?
                    .flatten();
                if let Some(fields) = receiver_fields {
                    struct_envs.push(fields);
                    child_env = Some(struct_envs.len() - 1);
                } else {
                    child_env = None;
                }
                if let Some(fields) = output_fields {
                    let mut last_index = BTreeMap::new();
                    for (index, item) in evaluation.iter().enumerate() {
                        last_index.insert(item.output_name.as_str(), index);
                    }
                    for (index, item) in evaluation.iter().enumerate() {
                        if last_index.get(item.output_name.as_str()) == Some(&index) {
                            if let Some(field_dtype) = fields.get(&item.output_name) {
                                eval_dtypes
                                    .entry((item.expr, child_env))
                                    .or_insert_with(|| field_dtype.clone());
                            }
                        }
                    }
                }
            }
            if let ExprNode::Alias { expr, .. } = &node {
                if let Some(dtype) = eval_dtypes.get(&(raw, env)).cloned() {
                    eval_dtypes.entry((*expr, env)).or_insert(dtype);
                }
            }
            if let ExprNode::Function {
                name,
                args,
                height,
                options,
            } = &mut node
            {
                match name.as_str() {
                    "StringFunction.JsonDecode"
                    | "StringFunction.ToInteger"
                    | "StringFunction.Strptime"
                    | "replace_strict"
                        if *height == FunctionHeight::Elementwise =>
                    {
                        // The typed visitor omits the requested dtype for these functions.
                        let dtype = self.scoped_expression_dtype(
                            raw,
                            env,
                            scope,
                            &eval_dtypes,
                            &struct_envs,
                        )?;
                        *options = options
                            .take()
                            .zip(dtype.as_ref().map(dtype_signature).transpose()?.flatten())
                            .map(|(signature, dtype)| format!("{signature} -> {dtype}"));
                    }
                    "as_struct" => {
                        if let Some(fields) = self.struct_members(
                            (raw, env),
                            args,
                            scope,
                            &eval_dtypes,
                            &as_struct_names,
                            &struct_envs,
                        )? {
                            node = ExprNode::Struct { fields };
                        }
                    }
                    "ListFunction.Concat" | "ArrayFunction.Concat" => {
                        let is_array = name == "ArrayFunction.Concat";
                        let container = if is_array { "Array" } else { "List" };
                        let mut container_args = Some(Vec::new());
                        for &arg in args.iter() {
                            let Some(dtype) = self.scoped_expression_dtype(
                                arg,
                                env,
                                scope,
                                &eval_dtypes,
                                &struct_envs,
                            )?
                            else {
                                container_args = None;
                                break;
                            };
                            if string(&dtype.call_method0("base_type")?)? == container {
                                container_args.as_mut().unwrap().push(arg);
                            }
                        }
                        if let Some(container_args) = container_args {
                            node = if is_array {
                                ExprNode::ConcatArray {
                                    args: args.clone(),
                                    array_args: container_args,
                                }
                            } else {
                                ExprNode::ConcatList {
                                    args: args.clone(),
                                    length_args: container_args,
                                }
                            };
                        }
                    }
                    _ => {}
                }
            }
            if let ExprNode::Function {
                name,
                args,
                options,
                ..
            } = &mut node
            {
                if name == "ArrayFunction.ToStruct" && options.is_none() {
                    if let [input_arg] = args.as_slice() {
                        if let (Some(input_dtype), Some(out_dtype)) = (
                            self.scoped_expression_dtype(
                                *input_arg,
                                env,
                                scope,
                                &eval_dtypes,
                                &struct_envs,
                            )?,
                            self.scoped_expression_dtype(
                                raw,
                                env,
                                scope,
                                &eval_dtypes,
                                &struct_envs,
                            )?,
                        ) {
                            let input_width = parse_array_width(&string(&input_dtype)?);
                            let struct_dtype =
                                out_dtype.py().import("polars")?.getattr("Struct")?;
                            if let Some(width) = input_width {
                                if out_dtype.is_instance(&struct_dtype)? {
                                    let fields: Vec<Object<'_>> = attr(&out_dtype, "fields")?;
                                    let names: Vec<String> = fields
                                        .iter()
                                        .map(|field| attr(field, "name"))
                                        .collect::<PyResult<_>>()?;
                                    let unique = names.iter().collect::<BTreeSet<_>>().len();
                                    if names.len() == width && unique == names.len() {
                                        *options = serde_json::to_string(&names).ok();
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if let ExprNode::Cast {
                source_dtype,
                expr,
                dtype,
                options,
            } = &mut node
            {
                let needs_source = dtype.starts_with("Struct({")
                    || dtype.starts_with("Array(")
                    || dtype.starts_with("List(")
                    || dtype == "String";
                if needs_source || matches!(options, Some(1 | 2)) {
                    let source = self.scoped_expression_dtype(
                        *expr,
                        env,
                        scope,
                        &eval_dtypes,
                        &struct_envs,
                    )?;
                    if let Some(source) = source {
                        let from = string(&source)?;
                        if matches!(options, Some(1 | 2)) && infallible_numeric_cast(&from, dtype) {
                            // Polars can lower strict widenings to overflowing casts.
                            *options = Some(0);
                        }
                        if needs_source || matches!(options, Some(1 | 2)) {
                            *source_dtype = Some(from);
                        }
                    }
                }
            }
            let is_struct_eval = matches!(node, ExprNode::StructEval { .. });
            let mut child_index = 0usize;
            visit_children(&mut node, |id| {
                let raw_child = *id;
                let target_env = if is_struct_eval && child_index == 0 {
                    env
                } else {
                    child_env
                };
                child_index += 1;
                *id = *ids.entry((raw_child, target_env)).or_insert_with(|| {
                    children.push((raw_child, target_env));
                    let id = next;
                    next += 1;
                    id
                });
            });
            if matches!(node, ExprNode::Window { .. }) {
                windows.push(current_id);
            }
            self.exprs.insert(current_id, node);
            stack.extend(children.into_iter().rev());
        }
        for (description, ids) in opaque {
            let whole_expression = ids == [root];
            self.finish_opaque(
                &description,
                &output_name,
                scope,
                ids,
                whole_expression,
                &mut next,
            )?;
        }
        for window in windows {
            self.expand_window_order(window);
        }
        Ok(NamedExpr {
            output_name,
            expr: root,
        })
    }

    fn expand_window_order(&mut self, id: ExprId) {
        let ExprNode::Window {
            order_by,
            order_options: Some(options),
            ..
        } = &self.exprs[&id]
        else {
            return;
        };
        let [key] = order_by.as_slice() else { return };
        if *options != WindowOrderOptions::default() {
            return;
        }
        let ExprNode::Function {
            name,
            args,
            options: Some(encoded),
            ..
        } = &self.exprs[key]
        else {
            return;
        };
        if name != "row_encode_ordered" {
            return;
        }
        let Ok(options) = serde_json::from_str::<WindowOrderOptions>(encoded) else {
            return;
        };
        let args = args.clone();
        if let Some(ExprNode::Window {
            order_by,
            order_options,
            ..
        }) = self.exprs.get_mut(&id)
        {
            *order_by = args;
            *order_options = Some(options);
        }
    }

    fn in_expr_scope<T>(
        &self,
        scope: &[FieldSchema],
        read: impl FnOnce() -> PyResult<T>,
    ) -> PyResult<T> {
        let current: usize = self.nt.call_method0("get_node")?.extract()?;
        let inputs: Vec<usize> = self.nt.call_method0("get_inputs")?.extract()?;
        let input = inputs
            .into_iter()
            .find(|input| self.nodes.contains_key(input) && self.input_schema(&[*input]) == scope)
            .unwrap_or(current);
        self.nt.call_method1("set_node", (input,))?;
        let result = read();
        self.nt.call_method1("set_node", (current,))?;
        result
    }

    pub(super) fn field_name(&self, id: ExprId) -> PyResult<Option<String>> {
        if let Some(name) = self.recovered_field_names.get(&id) {
            return Ok(Some(name.clone()));
        }
        const PREFIX: &str =
            "`field` is not allowed in this context\n\nThis error occurred in the following expression:\n\tfield(\"";
        const SUFFIX: &str = "\")\n";

        let Some(method) = self.nt.getattr_opt("get_dtype")? else {
            return Ok(None);
        };
        if !is_native_get_dtype(&method)? {
            return Ok(None);
        }
        match method.call1((id,)) {
            Ok(_) => Ok(None),
            Err(error) => {
                let py = self.nt.py();
                let invalid = py
                    .import("polars.exceptions")?
                    .getattr("InvalidOperationError")?;
                if !error.value(py).is_instance(&invalid)? {
                    return Err(error);
                }
                let message = error.value(py).str()?;
                let message = message.to_str()?;
                Ok(message
                    .strip_prefix(PREFIX)
                    .and_then(|rest| rest.strip_suffix(SUFFIX))
                    .map(str::to_owned))
            }
        }
    }

    fn struct_eval_has_unresolved_field(&self, evaluation: &[NamedExpr]) -> PyResult<bool> {
        let mut seen = BTreeSet::new();
        let mut stack: Vec<ExprId> = evaluation.iter().map(|item| item.expr).collect();
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                continue;
            }
            match visitor_result(self.nt.call_method1("view_expression", (id,)), self.nt.py())? {
                Ok(value) => {
                    if let Some(mut node) = read_expr(&value)? {
                        visit_children(&mut node, |child| stack.push(*child));
                    }
                }
                Err(error) => {
                    if error.value(self.nt.py()).str()?.to_str()? == "field"
                        && self.field_name(id)?.is_none()
                    {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    fn ensure_serialized_struct_evals(&mut self) -> PyResult<()> {
        if self.serialized_struct_evals.is_some() {
            return Ok(());
        }
        let current: usize = self.nt.call_method0("get_node")?.extract()?;
        let py = self.nt.py();
        let writer = Py::new(
            py,
            PlanWriter::for_plan_shape(super::preflight::DSL_BYTE_BUDGET),
        )?;
        let serialized = self
            .serialize_preflighted_plan_json(writer.bind(py), super::preflight::DSL_BYTE_BUDGET);
        self.nt.call_method1("set_node", (current,))?;
        let extracted = if serialized? {
            writer
                .borrow(py)
                .buffered_json()
                .map(|plan| collect_json_struct_evals(&plan))
        } else {
            None
        };
        self.serialized_struct_evals = Some(extracted);
        Ok(())
    }

    fn eval_display_safety_for(&mut self, output_name: &str) -> PyResult<EvalDisplaySafety> {
        if self.serialized_eval_safety.is_none() {
            let current: usize = self.nt.call_method0("get_node")?.extract()?;
            let py = self.nt.py();
            let writer = Py::new(
                py,
                PlanWriter::for_plan_shape(super::preflight::DSL_BYTE_BUDGET),
            )?;
            let serialized = self.serialize_preflighted_plan_json(
                writer.bind(py),
                super::preflight::DSL_BYTE_BUDGET,
            );
            self.nt.call_method1("set_node", (current,))?;
            let safety = if serialized? {
                match writer.borrow(py).buffered_json() {
                    Some(plan) => collect_serialized_eval_safety(&plan, py)?,
                    None => SerializedEvalSafety::unverified(),
                }
            } else {
                SerializedEvalSafety::unverified()
            };
            self.serialized_eval_safety = Some(safety);
        }
        let safety = self.serialized_eval_safety.as_ref().unwrap();
        Ok(safety.for_output(output_name))
    }

    // Polars 2.1 omits the expression snippet from `get_dtype` errors on `field`.
    // Recover field names from the bounded serialized DSL plan only when all
    // structurally matching StructEval nodes agree unanimously.
    fn recover_struct_eval_fields(
        &mut self,
        receiver: ExprId,
        evaluation: &[NamedExpr],
        with_fields: bool,
    ) -> PyResult<()> {
        self.ensure_serialized_struct_evals()?;
        let Some(candidates) = self
            .serialized_struct_evals
            .as_ref()
            .and_then(|v| v.as_deref())
        else {
            return Ok(());
        };
        let mut agreed: Option<BTreeMap<ExprId, String>> = None;
        for candidate in candidates {
            let mut bindings = BTreeMap::new();
            if self.match_struct_eval_json(
                candidate,
                receiver,
                evaluation,
                with_fields,
                &mut bindings,
                0,
            )? {
                match &agreed {
                    None => agreed = Some(bindings),
                    Some(prev) if prev == &bindings => {}
                    Some(_) => return Ok(()),
                }
            }
        }
        if let Some(bindings) = agreed {
            self.recovered_field_names.extend(bindings);
        }
        Ok(())
    }

    fn match_struct_eval_json(
        &self,
        json: &Value,
        receiver: ExprId,
        evaluation: &[NamedExpr],
        with_fields: bool,
        bindings: &mut BTreeMap<ExprId, String>,
        depth: usize,
    ) -> PyResult<bool> {
        if depth >= 64 {
            return Ok(false);
        }
        let expected_variant = if with_fields { "WithFields" } else { "Select" };
        if json.get("variant").and_then(Value::as_str) != Some(expected_variant) {
            return Ok(false);
        }
        let Some(json_recv) = json.get("expr") else {
            return Ok(false);
        };
        if !self.match_expr_json(json_recv, receiver, None, bindings, depth + 1)? {
            return Ok(false);
        }
        let Some(json_evals) = json.get("evaluation").and_then(Value::as_array) else {
            return Ok(false);
        };
        let mut ir_index = 0usize;
        for json_item in json_evals {
            let Some(expansion) = multi_field_expansion(json_item) else {
                return Ok(false);
            };
            for choice in expansion {
                let Some(ir_item) = evaluation.get(ir_index) else {
                    return Ok(false);
                };
                ir_index += 1;
                let inner_json = if let Some(alias) =
                    json_item.get("Alias").and_then(Value::as_array)
                {
                    if alias.len() != 2 || alias[1].as_str() != Some(ir_item.output_name.as_str()) {
                        return Ok(false);
                    }
                    &alias[0]
                } else {
                    json_item
                };
                if !self.match_expr_json(inner_json, ir_item.expr, choice, bindings, depth + 1)? {
                    return Ok(false);
                }
            }
        }
        Ok(ir_index == evaluation.len())
    }

    fn match_expr_json(
        &self,
        mut json: &Value,
        mut ir_id: ExprId,
        choice: Option<usize>,
        bindings: &mut BTreeMap<ExprId, String>,
        depth: usize,
    ) -> PyResult<bool> {
        if depth >= 64 {
            return Ok(false);
        }
        // Polars IR drops inner Alias wrappers inside StructEval receivers and Function args.
        for _ in 0..32 {
            if let Some(alias) = json.get("Alias").and_then(Value::as_array) {
                if alias.len() == 2 {
                    json = &alias[0];
                    continue;
                }
            }
            break;
        }
        let mut seen = BTreeSet::new();
        let value = loop {
            if !seen.insert(ir_id) {
                return Ok(false);
            }
            match visitor_result(
                self.nt.call_method1("view_expression", (ir_id,)),
                self.nt.py(),
            )? {
                Ok(value) => {
                    if kind(&value)? == "Alias" {
                        ir_id = attr(&value, "expr")?;
                        continue;
                    }
                    break value;
                }
                Err(error) => {
                    if error.value(self.nt.py()).str()?.to_str()? != "field" {
                        return Ok(false);
                    }
                    let Some(names) = json.get("Field").and_then(Value::as_array) else {
                        return Ok(false);
                    };
                    let selected = if names.len() == 1 {
                        names[0].as_str()
                    } else if let Some(index) = choice {
                        names.get(index).and_then(Value::as_str)
                    } else {
                        None
                    };
                    let Some(name) = selected else {
                        return Ok(false);
                    };
                    if let Some(existing) = bindings.get(&ir_id) {
                        return Ok(existing == name);
                    }
                    bindings.insert(ir_id, name.to_owned());
                    return Ok(true);
                }
            }
        };
        match kind(&value)?.as_str() {
            "Column" => Ok(json.get("Column").and_then(Value::as_str)
                == Some(attr::<String>(&value, "name")?.as_str())),
            "Len" => Ok(json.as_str() == Some("Len") || json.get("Len").is_some()),
            "Literal" => Ok(json.get("Literal").is_some()),
            "BinaryExpr" => {
                let Some(obj) = json.get("BinaryExpr") else {
                    return Ok(false);
                };
                let ir_op = string(&value.getattr("op")?)?;
                let ir_op = ir_op.strip_prefix("Operator.").unwrap_or(&ir_op);
                if obj.get("op").and_then(Value::as_str) != Some(ir_op) {
                    return Ok(false);
                }
                let (Some(jl), Some(jr)) = (obj.get("left"), obj.get("right")) else {
                    return Ok(false);
                };
                Ok(
                    self.match_expr_json(jl, attr(&value, "left")?, choice, bindings, depth + 1)?
                        && self.match_expr_json(
                            jr,
                            attr(&value, "right")?,
                            choice,
                            bindings,
                            depth + 1,
                        )?,
                )
            }
            "Cast" => {
                let inner_ir = attr(&value, "expr")?;
                if let Some(je) = json.pointer("/Cast/expr") {
                    self.match_expr_json(je, inner_ir, choice, bindings, depth + 1)
                } else {
                    // Polars IR inserts implicit type-coercion Cast nodes absent from DSL JSON.
                    self.match_expr_json(json, inner_ir, choice, bindings, depth + 1)
                }
            }
            "Ternary" => {
                let Some(obj) = json.get("Ternary") else {
                    return Ok(false);
                };
                let (Some(jp), Some(jt), Some(jf)) =
                    (obj.get("predicate"), obj.get("truthy"), obj.get("falsy"))
                else {
                    return Ok(false);
                };
                Ok(self.match_expr_json(
                    jp,
                    attr(&value, "predicate")?,
                    choice,
                    bindings,
                    depth + 1,
                )? && self.match_expr_json(
                    jt,
                    attr(&value, "truthy")?,
                    choice,
                    bindings,
                    depth + 1,
                )? && self.match_expr_json(
                    jf,
                    attr(&value, "falsy")?,
                    choice,
                    bindings,
                    depth + 1,
                )?)
            }
            "Sort" => {
                let Some(je) = json.pointer("/Sort/expr") else {
                    return Ok(false);
                };
                self.match_expr_json(je, attr(&value, "expr")?, choice, bindings, depth + 1)
            }
            "SortBy" => {
                let Some(obj) = json.get("SortBy") else {
                    return Ok(false);
                };
                let (Some(je), Some(jby)) =
                    (obj.get("expr"), obj.get("by").and_then(Value::as_array))
                else {
                    return Ok(false);
                };
                let by: Vec<ExprId> = attr(&value, "by")?;
                if by.len() != jby.len()
                    || !self.match_expr_json(
                        je,
                        attr(&value, "expr")?,
                        choice,
                        bindings,
                        depth + 1,
                    )?
                {
                    return Ok(false);
                }
                for (jb, b) in jby.iter().zip(by) {
                    if !self.match_expr_json(jb, b, choice, bindings, depth + 1)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            "Filter" => {
                let Some(obj) = json.get("Filter") else {
                    return Ok(false);
                };
                let (Some(ji), Some(jb)) = (obj.get("input"), obj.get("by")) else {
                    return Ok(false);
                };
                Ok(
                    self.match_expr_json(ji, attr(&value, "input")?, choice, bindings, depth + 1)?
                        && self.match_expr_json(
                            jb,
                            attr(&value, "by")?,
                            choice,
                            bindings,
                            depth + 1,
                        )?,
                )
            }
            "Gather" => {
                let Some(obj) = json.get("Gather") else {
                    return Ok(false);
                };
                let (Some(je), Some(ji)) = (obj.get("expr"), obj.get("idx")) else {
                    return Ok(false);
                };
                Ok(
                    self.match_expr_json(je, attr(&value, "expr")?, choice, bindings, depth + 1)?
                        && self.match_expr_json(
                            ji,
                            attr(&value, "idx")?,
                            choice,
                            bindings,
                            depth + 1,
                        )?,
                )
            }
            "Slice" => {
                let Some(obj) = json.get("Slice") else {
                    return Ok(false);
                };
                let (Some(ji), Some(jo), Some(jl)) =
                    (obj.get("input"), obj.get("offset"), obj.get("length"))
                else {
                    return Ok(false);
                };
                Ok(
                    self.match_expr_json(ji, attr(&value, "input")?, choice, bindings, depth + 1)?
                        && self.match_expr_json(
                            jo,
                            attr(&value, "offset")?,
                            choice,
                            bindings,
                            depth + 1,
                        )?
                        && self.match_expr_json(
                            jl,
                            attr(&value, "length")?,
                            choice,
                            bindings,
                            depth + 1,
                        )?,
                )
            }
            "Explode" => {
                let Some(ji) = json.pointer("/Explode/input") else {
                    return Ok(false);
                };
                self.match_expr_json(ji, attr(&value, "expr")?, choice, bindings, depth + 1)
            }
            "Window" => {
                let Some(obj) = json.get("Over").or_else(|| json.get("Window")) else {
                    return Ok(false);
                };
                let (Some(jf), Some(jp)) = (
                    obj.get("function"),
                    obj.get("partition_by").and_then(Value::as_array),
                ) else {
                    return Ok(false);
                };
                let part: Vec<ExprId> = attr(&value, "partition_by")?;
                if part.len() != jp.len()
                    || !self.match_expr_json(
                        jf,
                        attr(&value, "function")?,
                        choice,
                        bindings,
                        depth + 1,
                    )?
                {
                    return Ok(false);
                }
                for (jkey, key) in jp.iter().zip(part) {
                    if !self.match_expr_json(jkey, key, choice, bindings, depth + 1)? {
                        return Ok(false);
                    }
                }
                let ir_order: Option<ExprId> = attr(&value, "order_by")?;
                match (ir_order, obj.get("order_by")) {
                    (Some(order_id), Some(Value::Array(arr))) if !arr.is_empty() => {
                        if !self.match_expr_json(&arr[0], order_id, choice, bindings, depth + 1)? {
                            return Ok(false);
                        }
                    }
                    (None, None | Some(Value::Null)) => {}
                    _ => return Ok(false),
                }
                Ok(true)
            }
            "Agg" => {
                let Some(obj) = json.get("Agg").and_then(Value::as_object) else {
                    return Ok(false);
                };
                let Some((variant, payload)) = obj.iter().next() else {
                    return Ok(false);
                };
                let ir_name: String = attr(&value, "name")?;
                if normalize_ident(variant) != normalize_ident(&ir_name) {
                    return Ok(false);
                }
                let args: Vec<ExprId> = attr(&value, "arguments")?;
                let jargs: Vec<&Value> = if let Some(input) = payload.get("input") {
                    vec![input]
                } else if let (Some(expr), Some(q)) = (payload.get("expr"), payload.get("quantile"))
                {
                    vec![expr, q]
                } else {
                    vec![payload]
                };
                if args.len() != jargs.len() {
                    return Ok(false);
                }
                for (ja, a) in jargs.into_iter().zip(args) {
                    if !self.match_expr_json(ja, a, choice, bindings, depth + 1)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            "Function" => {
                let Some(obj) = json.get("Function") else {
                    return Ok(false);
                };
                let Some(jargs) = obj.get("input").and_then(Value::as_array) else {
                    return Ok(false);
                };
                let args: Vec<ExprId> = attr(&value, "input")?;
                if args.len() != jargs.len() {
                    return Ok(false);
                }
                let data = value.getattr("function_data")?;
                let head = if data.is_instance_of::<PyTuple>() {
                    data.get_item(0)?
                } else {
                    data.clone()
                };
                let ir_head = string(&head)?;
                if let Some(jfunc) = obj.get("function") {
                    if ir_head == "StructFunction.FieldByName" {
                        let expected_field: String = item(&data, 1)?;
                        if jfunc
                            .pointer("/StructExpr/FieldByName")
                            .and_then(Value::as_str)
                            != Some(expected_field.as_str())
                        {
                            return Ok(false);
                        }
                    } else if let (Some(a), Some(b)) =
                        (ir_function_leaf(&ir_head), json_function_leaf(jfunc))
                    {
                        if a != b {
                            return Ok(false);
                        }
                    }
                }
                for (ja, a) in jargs.iter().zip(args) {
                    if !self.match_expr_json(ja, a, choice, bindings, depth + 1)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            "StructEval" => {
                let Some(jse) = json.get("StructEval") else {
                    return Ok(false);
                };
                let Some(ExprNode::StructEval {
                    expr,
                    evaluation,
                    with_fields,
                }) = read_expr(&value)?
                else {
                    return Ok(false);
                };
                self.match_struct_eval_json(
                    jse,
                    expr,
                    &evaluation,
                    with_fields,
                    bindings,
                    depth + 1,
                )
            }
            _ => Ok(false),
        }
    }

    fn scoped_expression_dtype(
        &self,
        mut raw: ExprId,
        env: Option<usize>,
        scope: &[FieldSchema],
        eval_dtypes: &BTreeMap<(ExprId, Option<usize>), Object<'py>>,
        struct_envs: &[BTreeMap<String, Object<'py>>],
    ) -> PyResult<Option<Object<'py>>> {
        let mut seen = BTreeSet::new();
        while seen.insert(raw) {
            if let Some(dtype) = eval_dtypes.get(&(raw, env)) {
                return Ok(Some(dtype.clone()));
            }
            match visitor_result(
                self.nt.call_method1("view_expression", (raw,)),
                self.nt.py(),
            )? {
                Ok(value) => match kind(&value)?.as_str() {
                    "Alias" => {
                        raw = attr(&value, "expr")?;
                        continue;
                    }
                    "Cast" => return Ok(Some(value.getattr("dtype")?)),
                    "Function" => {
                        let data = value.getattr("function_data")?;
                        let head = if data.is_instance_of::<PyTuple>() {
                            data.get_item(0)?
                        } else {
                            data.clone()
                        };
                        let name = string(&head)?;
                        let args: Vec<ExprId> = attr(&value, "input")?;
                        if name == "set_sorted" && args.len() == 1 {
                            raw = args[0];
                            continue;
                        }
                        if name == "StructFunction.FieldByName" && args.len() == 1 {
                            let field_name: String = item(&data, 1)?;
                            if let Some(fields) = self
                                .scoped_expression_dtype(
                                    args[0],
                                    env,
                                    scope,
                                    eval_dtypes,
                                    struct_envs,
                                )?
                                .map(|dtype| struct_field_map(&dtype))
                                .transpose()?
                                .flatten()
                                .or(self.inferred_struct_field_dtypes(
                                    args[0],
                                    env,
                                    scope,
                                    eval_dtypes,
                                    struct_envs,
                                    0,
                                )?)
                            {
                                if let Some(dtype) = fields.get(&field_name) {
                                    return Ok(Some(dtype.clone()));
                                }
                            }
                        }
                        break;
                    }
                    _ => break,
                },
                Err(error) => {
                    if error.value(self.nt.py()).str()?.to_str()? == "field" {
                        if let Some(fields) = env.map(|index| &struct_envs[index]) {
                            return Ok(self
                                .field_name(raw)?
                                .and_then(|name| fields.get(&name).cloned()));
                        }
                    }
                    break;
                }
            }
        }
        self.in_expr_scope(scope, || self.expression_dtype(raw))
    }

    fn expression_dtype(&self, id: ExprId) -> PyResult<Option<Object<'py>>> {
        let Some(method) = self.nt.getattr_opt("get_dtype")? else {
            return Ok(None);
        };
        let native = is_native_get_dtype(&method)?;
        match method.call1((id,)) {
            Ok(dtype) => Ok(Some(dtype)),
            Err(error) if native => {
                let py = self.nt.py();
                if error.is_instance_of::<pyo3::exceptions::PyNotImplementedError>(py) {
                    return Ok(None);
                }
                let invalid = py
                    .import("polars.exceptions")?
                    .getattr("InvalidOperationError")?;
                if error.value(py).is_instance(&invalid)?
                    && error
                        .value(py)
                        .str()?
                        .to_str()?
                        .starts_with("`field` is not allowed in this context")
                {
                    return Ok(None);
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn inferred_struct_field_dtypes(
        &self,
        mut raw: ExprId,
        env: Option<usize>,
        scope: &[FieldSchema],
        eval_dtypes: &BTreeMap<(ExprId, Option<usize>), Object<'py>>,
        struct_envs: &[BTreeMap<String, Object<'py>>],
        depth: usize,
    ) -> PyResult<Option<BTreeMap<String, Object<'py>>>> {
        if depth >= 16 {
            return Ok(None);
        }
        let mut seen = BTreeSet::new();
        while seen.insert(raw) {
            let Ok(value) = visitor_result(
                self.nt.call_method1("view_expression", (raw,)),
                self.nt.py(),
            )?
            else {
                return Ok(None);
            };
            match kind(&value)?.as_str() {
                "Alias" => {
                    raw = attr(&value, "expr")?;
                    continue;
                }
                "Cast" => return struct_field_map(&value.getattr("dtype")?),
                "Function" => {
                    let data = value.getattr("function_data")?;
                    let head = if data.is_instance_of::<PyTuple>() {
                        data.get_item(0)?
                    } else {
                        data
                    };
                    let name = string(&head)?;
                    let args: Vec<ExprId> = attr(&value, "input")?;
                    if name == "set_sorted" && args.len() == 1 {
                        raw = args[0];
                        continue;
                    }
                    // The visitor omits argument aliases on as_struct; without a
                    // resolved Struct dtype we cannot recover member names safely.
                    return Ok(None);
                }
                "StructEval" => {
                    let Some(ExprNode::StructEval {
                        expr: inner_recv,
                        evaluation,
                        with_fields,
                    }) = read_expr(&value)?
                    else {
                        return Ok(None);
                    };
                    let mut recv_fields = self
                        .scoped_expression_dtype(inner_recv, env, scope, eval_dtypes, struct_envs)?
                        .map(|dtype| struct_field_map(&dtype))
                        .transpose()?
                        .flatten();
                    if recv_fields.is_none() {
                        recv_fields = self.inferred_struct_field_dtypes(
                            inner_recv,
                            env,
                            scope,
                            eval_dtypes,
                            struct_envs,
                            depth + 1,
                        )?;
                    }
                    let mut nested_envs = struct_envs.to_vec();
                    let inner_env = recv_fields.clone().map(|fields| {
                        nested_envs.push(fields);
                        nested_envs.len() - 1
                    });
                    let mut map = if with_fields {
                        recv_fields.unwrap_or_default()
                    } else {
                        BTreeMap::new()
                    };
                    for item in evaluation {
                        if let Some(dtype) = self.scoped_expression_dtype(
                            item.expr,
                            inner_env,
                            scope,
                            eval_dtypes,
                            &nested_envs,
                        )? {
                            map.insert(item.output_name, dtype);
                        } else {
                            map.remove(&item.output_name);
                        }
                    }
                    return Ok((!map.is_empty()).then_some(map));
                }
                _ => return Ok(None),
            }
        }
        Ok(None)
    }

    fn as_struct_receiver(&self, mut raw: ExprId) -> PyResult<Option<(ExprId, Vec<ExprId>)>> {
        let mut seen = BTreeSet::new();
        while seen.insert(raw) {
            let Ok(value) = visitor_result(
                self.nt.call_method1("view_expression", (raw,)),
                self.nt.py(),
            )?
            else {
                return Ok(None);
            };
            match kind(&value)?.as_str() {
                "Alias" => raw = attr(&value, "expr")?,
                "Function" => {
                    let data = value.getattr("function_data")?;
                    let head = if data.is_instance_of::<PyTuple>() {
                        data.get_item(0)?
                    } else {
                        data
                    };
                    let name = string(&head)?;
                    let args: Vec<ExprId> = attr(&value, "input")?;
                    if name == "set_sorted" && args.len() == 1 {
                        raw = args[0];
                        continue;
                    }
                    if name == "as_struct" {
                        return Ok(Some((raw, args)));
                    }
                    return Ok(None);
                }
                _ => return Ok(None),
            }
        }
        Ok(None)
    }

    fn struct_members(
        &self,
        (raw, env): (ExprId, Option<usize>),
        args: &[ExprId],
        scope: &[FieldSchema],
        eval_dtypes: &BTreeMap<(ExprId, Option<usize>), Object<'py>>,
        as_struct_names: &BTreeMap<(ExprId, Option<usize>), Vec<String>>,
        struct_envs: &[BTreeMap<String, Object<'py>>],
    ) -> PyResult<Option<Vec<NamedExpr>>> {
        // The visitor exposes argument IDs without their aliases. The resolved
        // struct dtype retains those names, using the schema the expression reads.
        if let Some(names) = as_struct_names.get(&(raw, env)) {
            if names.len() == args.len() {
                return Ok(Some(
                    names
                        .iter()
                        .zip(args)
                        .map(|(name, &expr)| NamedExpr {
                            output_name: name.clone(),
                            expr,
                        })
                        .collect(),
                ));
            }
        }
        let dtype = self.scoped_expression_dtype(raw, env, scope, eval_dtypes, struct_envs)?;
        let Some(dtype) = dtype else {
            return Ok(None);
        };
        let struct_dtype = dtype.py().import("polars")?.getattr("Struct")?;
        if !dtype.is_instance(&struct_dtype)? {
            return Ok(None);
        }
        let fields: Vec<Object<'py>> = attr(&dtype, "fields")?;
        if fields.len() != args.len() {
            return Ok(None);
        }
        fields
            .iter()
            .zip(args)
            .map(|(field, &expr)| {
                Ok(NamedExpr {
                    output_name: attr(field, "name")?,
                    expr,
                })
            })
            .collect::<PyResult<_>>()
            .map(Some)
    }

    pub(super) fn expression_columns(&self, expr: ExprId) -> BTreeSet<String> {
        let mut columns = BTreeSet::new();
        let mut visited = BTreeSet::new();
        let mut stack = vec![expr];
        while let Some(id) = stack.pop() {
            if !visited.insert(id) {
                continue;
            }
            match self.exprs[&id].clone() {
                ExprNode::Column(name) => {
                    columns.insert(name);
                }
                ExprNode::Opaque {
                    referenced_columns, ..
                } => columns.extend(referenced_columns),
                mut expr => visit_children(&mut expr, |child| stack.push(*child)),
            }
        }
        columns
    }

    fn prepare_display(&mut self) -> PyResult<()> {
        if self.display_tokens.is_some() {
            return Ok(());
        }
        let current: NodeId = self.nt.call_method0("get_node")?.extract()?;
        let multiline = |name: &str| name.contains(['\n', '\r']);
        let mut tokens = BTreeSet::new();
        let trustworthy = !self
            .source_tags
            .values()
            .any(|tag| multiline(&tag.name) || tag.uri.as_deref().is_some_and(multiline))
            && self.visit_plan_occurrences(self.root, |id, node, _, _| {
                let Ok(node) = node else {
                    if super::scan::is_ipc(node, self.nt.py()) {
                        return Ok(self
                            .ipc_scans
                            .get(&id)
                            .is_some_and(|scan| scan.paths.iter().all(|p| !multiline(p))));
                    }
                    return Ok(!node
                        .as_ref()
                        .unwrap_err()
                        .is_instance_of::<pyo3::exceptions::PyValueError>(self.nt.py()));
                };
                match kind(node)?.as_str() {
                    "Scan"
                        if attr::<Vec<String>>(node, "paths")?
                            .iter()
                            .any(|p| multiline(p)) =>
                    {
                        return Ok(false)
                    }
                    "PythonScan"
                        if super::opt_attr::<String>(node, "source_name")?
                            .as_deref()
                            .is_some_and(multiline) =>
                    {
                        return Ok(false)
                    }
                    "Sink" => {
                        let payload: String = attr(node, "payload")?;
                        let value = serde_json::from_str(&payload).map_err(|err| {
                            pyo3::exceptions::PyValueError::new_err(err.to_string())
                        })?;
                        if super::sink_target(&value)
                            .0
                            .as_deref()
                            .is_some_and(multiline)
                        {
                            return Ok(false);
                        }
                    }
                    "DataFrameScan" => {
                        let names: Vec<String> =
                            node.getattr("df")?.call_method0("columns")?.extract()?;
                        if names
                            .iter()
                            .take(4)
                            .any(|name| name.contains(['"', '\\', '\n', '\r']))
                        {
                            let mut shown: Vec<_> = names
                                .iter()
                                .take(4)
                                .map(|name| format!("\"{name}\""))
                                .collect();
                            if names.len() > 4 {
                                shown.push("...".into());
                            }
                            tokens.insert((
                                format!("DF [{}]; PROJECT", shown.join(", ")),
                                "DF []; PROJECT".into(),
                            ));
                        }
                    }
                    _ => {}
                }
                const MAX_EXPRS: usize = 100_000;
                for field in super::node_schema(&self.nt)? {
                    collect_struct_field_tokens(&field, &mut tokens);
                }
                let mut seen_exprs = BTreeSet::new();
                let mut expr_stack = Vec::new();
                for expr in self.nt.call_method0("get_exprs")?.try_iter()? {
                    let expr = expr?;
                    let name: String = attr(&expr, "output_name")?;
                    if let Some(token) = escaped_token(".alias", &name) {
                        tokens.insert(token);
                    }
                    expr_stack.push(attr::<ExprId>(&expr, "node")?);
                }
                while let Some(expr_id) = expr_stack.pop() {
                    if !seen_exprs.insert(expr_id) {
                        continue;
                    }
                    if seen_exprs.len() > MAX_EXPRS {
                        return Ok(false);
                    }
                    let value = match visitor_result(
                        self.nt.call_method1("view_expression", (expr_id,)),
                        self.nt.py(),
                    )? {
                        Ok(value) => value,
                        Err(error) => {
                            if error.value(self.nt.py()).str()?.to_str()? == "field" {
                                let Some(name) = self.field_name(expr_id)? else {
                                    return Ok(false);
                                };
                                if name.contains("\")") || multiline(&name) {
                                    return Ok(false);
                                }
                                if let Some(token) = escaped_token("field", &name) {
                                    tokens.insert(token);
                                }
                            }
                            continue;
                        }
                    };
                    if kind(&value)? == "Alias" {
                        let name: String = attr(&value, "name")?;
                        if name.contains("\")") || multiline(&name) {
                            return Ok(false);
                        }
                        if let Some(token) = escaped_token(".alias", &name) {
                            tokens.insert(token);
                        }
                    }
                    if let Some(mut typed) = read_expr(&value)? {
                        if let ExprNode::StructEval { evaluation, .. } = &typed {
                            for item in evaluation {
                                if item.output_name.contains("\")") || multiline(&item.output_name)
                                {
                                    return Ok(false);
                                }
                                if let Some(token) = escaped_token(".alias", &item.output_name) {
                                    tokens.insert(token);
                                }
                            }
                        }
                        if let ExprNode::StructField { name, .. } = &typed {
                            if name.contains("\")") || multiline(name) {
                                return Ok(false);
                            }
                        }
                        visit_children(&mut typed, |child| expr_stack.push(*child));
                    }
                }
                Ok(true)
            })?;
        self.nt.call_method1("set_node", (current,))?;
        if !trustworthy {
            self.explain_plan = Some(String::new());
        } else if self.explain_plan.is_none() {
            self.explain_plan = self
                .resolved
                .as_ref()
                .map(|ldf| ldf.call_method0("describe_plan")?.extract::<String>())
                .transpose()?;
        }
        self.display_tokens = Some(tokens.into_iter().collect());
        Ok(())
    }

    fn finish_opaque(
        &mut self,
        error: &str,
        output_name: &str,
        scope: &[FieldSchema],
        ids: Vec<ExprId>,
        whole_expression: bool,
        next: &mut ExprId,
    ) -> PyResult<()> {
        self.prepare_display()?;
        let markers: &[&str] = match error {
            "anonymousfunction" => &[".python_udf("],
            "binary expr" => &[".bin."],
            "categorical expr" => &[".cat."],
            "fold" => &[".fold("],
            "cum_fold" => &[".cum_fold("],
            "reduce" => &[".reduce("],
            "cum_reduce" => &[".cum_reduce("],
            "row_encode" => &[".row_encode("],
            // Polars reports "list.eval" for both list and array evaluation.
            "list.eval" | "arr.eval" | "array.eval" => &[
                ".list.eval(",
                ".list.agg(",
                ".cumulative_eval(",
                ".array.eval(",
                ".arr.eval(",
                ".array.agg(",
                ".arr.agg(",
            ],
            _ => &[],
        };
        let display_scope = if error == "anonymousfunction" {
            self.udf_display_scope(scope)?
        } else {
            Some(std::borrow::Cow::Borrowed(scope))
        };
        let plan = self.explain_plan.as_deref().unwrap_or_default();
        let recovered = display_scope.as_deref().and_then(|fields| {
            explained_operands(
                plan,
                self.explain_scope,
                (
                    &self.source_tags,
                    self.display_tokens.as_deref().unwrap_or_default(),
                ),
                output_name,
                markers,
                fields,
                (ids.len(), whole_expression),
            )
        });
        for (i, id) in ids.into_iter().enumerate() {
            let (marker, referenced_columns, display) = match recovered.as_ref() {
                Some(operands) => operands[i].clone(),
                None => (
                    None,
                    scope.iter().map(|field| field.name.clone()).collect(),
                    None,
                ),
            };
            if let Some(display) = display {
                if error == "row_encode" {
                    if self.row_encoding_orders.is_none() {
                        self.row_encoding_orders =
                            Some(self.serialized_row_encoding_orders()?.unwrap_or_default());
                    }
                    if let Some(node) = self.recover_row_encoding(&display, scope, next) {
                        self.exprs.insert(id, node);
                        continue;
                    }
                }
                let is_eval_marker = matches!(
                    marker,
                    Some(
                        ".list.eval("
                            | ".list.agg("
                            | ".array.eval("
                            | ".arr.eval("
                            | ".array.agg("
                            | ".arr.agg("
                    )
                );
                let eval_safety =
                    if !is_eval_marker || display_has_no_unverified_strings(&display, scope) {
                        EvalDisplaySafety::Safe
                    } else {
                        self.eval_display_safety_for(output_name)?
                    };
                if is_eval_marker && eval_safety == EvalDisplaySafety::UnsafeQuote {
                    let description = match marker {
                        Some(".list.eval(" | ".list.agg(") => "opaque_udf:list.eval",
                        _ => "opaque_udf:arr.eval",
                    };
                    self.exprs.insert(
                        id,
                        ExprNode::Opaque {
                            description: description.into(),
                            referenced_columns: scope
                                .iter()
                                .map(|field| field.name.clone())
                                .collect(),
                        },
                    );
                    continue;
                }
                let mut nodes = Vec::new();
                let exact = if is_eval_marker && eval_safety == EvalDisplaySafety::Safe {
                    recover_list_eval_exact(&display, scope, &mut nodes)
                } else {
                    None
                };
                if let Some(root) = exact.or_else(|| {
                    nodes.clear();
                    recover_builtin(&display, scope, &mut nodes, 0, false)
                }) {
                    let offset = *next;
                    *next += nodes.len();
                    for (index, mut node) in nodes.into_iter().enumerate() {
                        visit_children(&mut node, |child| *child += offset);
                        self.exprs.insert(index + offset, node);
                    }
                    if exact.is_some() {
                        let node = self.exprs[&(root + offset)].clone();
                        self.exprs.insert(id, node);
                        continue;
                    }
                    self.exprs.insert(
                        id,
                        ExprNode::Inferred {
                            expr: root + offset,
                            null_inputs: matches!(marker, Some(".list.eval(" | ".list.agg("))
                                .then_some(referenced_columns),
                        },
                    );
                    continue;
                }
            }
            let description = match marker {
                Some(".list.eval(" | ".list.agg(") => "opaque_udf:list.eval",
                Some(".cumulative_eval(") => "opaque_udf:cumulative_eval",
                Some(".arr.eval(" | ".array.eval(" | ".arr.agg(" | ".array.agg(") => {
                    "opaque_udf:arr.eval"
                }
                _ if error == "anonymousfunction" => "opaque_udf:python expression",
                _ => error,
            };
            self.exprs.insert(
                id,
                ExprNode::Opaque {
                    description: description.into(),
                    referenced_columns,
                },
            );
        }
        Ok(())
    }

    /// Column names in the display are unescaped. When a physical name spells
    /// a column call followed by expression syntax, use the typed arena to rule out interpretations.
    /// If both are possible, keep the ordinary conservative opaque fallback.
    fn udf_display_scope<'s>(
        &mut self,
        scope: &'s [FieldSchema],
    ) -> PyResult<Option<std::borrow::Cow<'s, [FieldSchema]>>> {
        let compound = |field: &FieldSchema| field.name.contains("\")");
        if !scope.iter().any(compound) {
            return Ok(Some(std::borrow::Cow::Borrowed(scope)));
        }
        if self.resolved.is_none() {
            return Ok(None);
        }
        if self.arena_columns.is_none() {
            // An empty insertion returns the arena length without adding a node.
            let (_, size): (Vec<usize>, usize) = self
                .nt
                .call_method1("add_expressions", (Vec::<usize>::new(),))?
                .extract()?;
            let mut columns = BTreeSet::new();
            if size <= 100_000 {
                for id in 0..size {
                    if let Ok(expr) = visitor_result(
                        self.nt.call_method1("view_expression", (id,)),
                        self.nt.py(),
                    )? {
                        if kind(&expr)? == "Column" {
                            columns.insert(attr::<String>(&expr, "name")?);
                        }
                    }
                }
            }
            self.arena_columns = Some(columns);
        }
        let columns = self.arena_columns.as_ref().unwrap();
        if columns.is_empty() {
            return Ok(None);
        }
        let fields: Vec<_> = scope
            .iter()
            .filter(|f| columns.contains(&f.name))
            .cloned()
            .collect();
        for field in fields.iter().filter(|f| compound(f)) {
            let names = named_columns(&format!("col(\"{}\")", field.name));
            if names.len() < 2 || names.iter().all(|n| columns.contains(n)) {
                return Ok(None);
            }
        }
        Ok(Some(std::borrow::Cow::Owned(fields)))
    }

    fn recover_row_encoding(
        &mut self,
        display: &str,
        scope: &[FieldSchema],
        next: &mut ExprId,
    ) -> Option<ExprNode> {
        let (receiver, tail) = display.split_once(".row_encode([")?;
        let (arguments, tail) = split_expressions(tail);
        if tail != ")" {
            return None;
        }
        let keys: Vec<_> = std::iter::once(receiver)
            .chain(arguments)
            .map(RowEncodingKey::from_display)
            .collect::<Option<_>>()?;
        if !keys
            .iter()
            .all(|key| scope.iter().any(|field| field.name == key.column()))
        {
            return None;
        }
        let options = self.row_encoding_orders.as_ref()?.get(&keys)?.as_ref()?;
        let options = serde_json::to_string(options).ok()?;
        let args = keys
            .iter()
            .map(|key| {
                let id = *next;
                *next += 1;
                self.exprs
                    .insert(id, ExprNode::Column(key.column().to_owned()));
                if matches!(key, RowEncodingKey::NegatedColumn(_)) {
                    let negated = *next;
                    *next += 1;
                    self.exprs.insert(
                        negated,
                        ExprNode::Function {
                            name: "negate".into(),
                            args: vec![id],
                            height: FunctionHeight::Elementwise,
                            options: None,
                        },
                    );
                    negated
                } else {
                    id
                }
            })
            .collect();
        Some(ExprNode::Function {
            options: Some(options),
            name: "row_encode_ordered".into(),
            args,
            height: FunctionHeight::Elementwise,
        })
    }

    // The 2.1 visitor hides row encoding operands and flags. Verify the flags
    // against the bounded serialized plan before using the displayed columns.
    fn serialized_row_encoding_orders(&self) -> PyResult<Option<RowEncodingOrders>> {
        let current: usize = self.nt.call_method0("get_node")?.extract()?;
        let small = self
            .plan_serialization_preflight(
                false,
                Some("row_encode"),
                super::join_validation::SCAN_BYTE_BUDGET,
                |_, _, _| Ok(()),
            )
            .and_then(|fits| {
                if fits == super::SerializationStatus::Complete {
                    self.folded_plan_ir_fits(super::join_validation::SCAN_BYTE_BUDGET, 4)
                } else {
                    Ok(false)
                }
            });
        self.nt.call_method1("set_node", (current,))?;
        if !small? {
            return Ok(None);
        }
        let py = self.frame.py();
        let binary = Py::new(py, PlanWriter::buffered(false))?;
        if !self.serialize_plan("serialize_binary", binary.bind(py))?
            || !binary.borrow(py).binary_fits_budget(4)
        {
            return Ok(None);
        }
        let writer = Py::new(py, PlanWriter::buffered(false))?;
        if !self.serialize_plan("serialize_json", writer.bind(py))? {
            return Ok(None);
        }
        let plan = writer.borrow(py).buffered_json();
        Ok(plan.as_ref().and_then(row_encoding_orders))
    }
}

fn row_encoding_orders(plan: &Value) -> Option<RowEncodingOrders> {
    let mut orders = BTreeMap::new();
    let mut pending = vec![plan];
    while let Some(value) = pending.pop() {
        if let Some(encoding) = value.pointer("/Function/function/RowEncode") {
            // A non-column expression can lower to a plain column in explain().
            // In that case the display is insufficient to identify the encoder.
            let keys: Vec<_> = value
                .pointer("/Function/input")?
                .as_array()?
                .iter()
                .map(RowEncodingKey::from_serialized)
                .collect::<Option<_>>()?;
            let options = encoding.get("Ordered").and_then(|ordered| {
                if !ordered.get("broadcast_nulls")?.is_null() {
                    return None;
                }
                let descending = serde_json::from_value(ordered.get("descending")?.clone()).ok()?;
                let nulls_last = serde_json::from_value(ordered.get("nulls_last")?.clone()).ok()?;
                uniform_row_order(keys.len(), descending, nulls_last)
            });
            let entry = orders.entry(keys).or_insert(options);
            if *entry != options {
                *entry = None;
            }
        }
        match value {
            Value::Object(obj) => pending.extend(obj.values()),
            Value::Array(items) => pending.extend(
                items
                    .iter()
                    .filter(|item| item.is_object() || item.is_array()),
            ),
            _ => {}
        }
    }
    Some(orders)
}

pub(super) fn read_expr(expr: &Object<'_>) -> PyResult<Option<ExprNode>> {
    Ok(Some(match kind(expr)?.as_str() {
        "Column" => ExprNode::Column(attr(expr, "name")?),
        "Literal" => {
            let value = expr.getattr("value")?;
            let series = kind(&value)? == "PySeries";
            let known_len = if series {
                Some(value.call_method0("len")?.extract::<usize>()?)
            } else {
                value.cast::<PyList>().ok().map(|list| list.len())
            };
            let is_series = series && known_len != Some(1);
            let non_null = if series {
                !value.call_method0("has_nulls")?.extract::<bool>()?
            } else {
                !value.is_none()
            };
            let all_null = if series {
                known_len.is_some_and(|len| len > 0)
                    && value.call_method0("null_count")?.extract::<usize>()? == known_len.unwrap()
            } else {
                value.is_none()
            };
            let dtype = expr.getattr("dtype")?;
            let value = if series
                && !is_series
                && (dtype.call_method0("is_integer")?.is_truthy()? || string(&dtype)? == "Boolean")
            {
                // A singleton integer or Boolean series broadcasts a lossless scalar.
                value.call_method1("get_index", (0,))?
            } else {
                value
            };
            ExprNode::Literal {
                is_series,
                known_len: if series && !is_series {
                    None
                } else {
                    known_len
                },
                non_null: Some(non_null),
                all_null,
                value: string(&value)?,
                // Lists carry their width even when they are scalar literals.
                dtype: if is_series
                    || scalar_option(&value)
                    || value.cast::<PyList>().is_ok()
                    || string(&dtype.call_method0("base_type")?)? == "Struct"
                {
                    string(&dtype)?
                } else {
                    String::new()
                },
            }
        }
        "Alias" => ExprNode::Alias {
            expr: attr(expr, "expr")?,
            name: attr(expr, "name")?,
        },
        "BinaryExpr" => ExprNode::BinaryExpr {
            left: attr(expr, "left")?,
            op: string(&expr.getattr("op")?)?,
            right: attr(expr, "right")?,
        },
        "Cast" => ExprNode::Cast {
            source_dtype: None,
            options: Some(attr(expr, "options")?),
            expr: attr(expr, "expr")?,
            dtype: string(&expr.getattr("dtype")?)?,
        },
        "Agg" => {
            let mut name: String = attr(expr, "name")?;
            if name == "count" && attr::<bool>(expr, "options")? {
                name = "len".into();
            }
            ExprNode::Agg {
                name,
                args: attr(expr, "arguments")?,
            }
        }
        "Ternary" => ExprNode::Ternary {
            predicate: attr(expr, "predicate")?,
            truthy: attr(expr, "truthy")?,
            falsy: attr(expr, "falsy")?,
        },
        "Window" => {
            let order_by: Option<ExprId> = attr(expr, "order_by")?;
            let order_options = if order_by.is_some() {
                Some(WindowOrderOptions {
                    descending: attr(expr, "order_by_descending")?,
                    nulls_last: attr(expr, "order_by_nulls_last")?,
                })
            } else {
                None
            };
            let mapping = attr::<String>(&expr.getattr("options")?, "kind")?;
            ExprNode::Window {
                function: attr(expr, "function")?,
                partition_by: attr(expr, "partition_by")?,
                order_by: order_by.into_iter().collect(),
                order_options,
                explode_mapping: mapping == "explode",
                join_mapping: mapping == "join",
                rolling: false,
            }
        }
        "Rolling" => ExprNode::Window {
            function: attr(expr, "function")?,
            partition_by: Vec::new(),
            order_by: vec![attr(expr, "index_column")?],
            order_options: None,
            explode_mapping: false,
            join_mapping: false,
            rolling: true,
        },
        "Function" => {
            let data = expr.getattr("function_data")?;
            let head = if data.is_instance_of::<PyTuple>() {
                data.get_item(0)?
            } else {
                data.clone()
            };
            let name = string(&head)?;
            let args: Vec<ExprId> = attr(expr, "input")?;
            match (name.as_str(), args.as_slice()) {
                ("set_sorted", [expr]) => ExprNode::Alias {
                    expr: *expr,
                    name: String::new(),
                },
                ("StructFunction.FieldByName", [expr]) => ExprNode::StructField {
                    expr: *expr,
                    name: item(&data, 1)?,
                },
                // Polars uses the same function for bottom-k, with reversed ordering options.
                ("top_k_by" | "bottom_k_by", [expr, k, by @ ..]) => ExprNode::TopKBy {
                    expr: *expr,
                    k: *k,
                    by: by.to_vec(),
                },
                ("top_k" | "bottom_k", [expr, k]) => ExprNode::TopKBy {
                    expr: *expr,
                    k: *k,
                    by: Vec::new(),
                },
                ("ListFunction.Diff", _) if item::<String>(&data, 2)? == "drop" => {
                    ExprNode::Function {
                        options: function_options(&name, &data, expr)?,
                        name: "ListFunction.Diff(drop)".into(),
                        args,
                        height: FunctionHeight::Elementwise,
                    }
                }
                ("ArrayFunction.Explode", [expr]) => {
                    let options = (item::<bool>(&data, 1)?, item::<bool>(&data, 2)?);
                    ExprNode::Explode {
                        expr: *expr,
                        preserves_rows: options.0 && options.1,
                        options: Some(options),
                    }
                }
                ("min_by" | "max_by", [expr, by]) => ExprNode::MinMaxBy {
                    name,
                    expr: *expr,
                    by: *by,
                },
                ("arg_max", _) if data.is_instance_of::<PyTuple>() && data.len()? > 1 => {
                    ExprNode::Function {
                        options: None,
                        height: FunctionHeight::Preserving,
                        name: "arg_sort".into(),
                        args,
                    }
                }
                ("BooleanFunction.Any" | "BooleanFunction.All", _) => ExprNode::Agg {
                    name: if data.is_instance_of::<PyTuple>() && !item::<bool>(&data, 1)? {
                        format!("{name}(ignore_nulls=false)")
                    } else {
                        name
                    },
                    args,
                },
                (
                    "nan_min"
                    | "nan_max"
                    | "quantile"
                    | "n_unique"
                    | "approx_n_unique"
                    | "null_count"
                    | "product"
                    | "skew"
                    | "kurtosis"
                    | "arg_min"
                    | "arg_max"
                    | "entropy"
                    | "corr"
                    | "cov"
                    | "StringFunction.ConcatVertical"
                    | "BitwiseFunction.And"
                    | "BitwiseFunction.Or"
                    | "BitwiseFunction.Xor"
                    | "index_of"
                    | "BooleanFunction.IsSorted"
                    | "BooleanFunction.IsEmpty"
                    | "BooleanFunction.HasNulls",
                    _,
                ) => ExprNode::Agg { name, args },
                _ => {
                    let options = function_options(&name, &data, expr)?;
                    ExprNode::Function {
                        height: function_height(&name, &data)?,
                        name,
                        args,
                        options,
                    }
                }
            }
        }
        "Sort" => {
            let (_, nulls_last, descending) = attr::<(bool, bool, bool)>(expr, "options")?;
            ExprNode::Sort {
                expr: attr(expr, "expr")?,
                descending,
                nulls_last: Some(nulls_last),
            }
        }
        "SortBy" => {
            let (maintain_order, mut nulls_last, mut descending) =
                attr::<(bool, Vec<bool>, Vec<bool>)>(expr, "sort_options")?;
            let by: Vec<ExprId> = attr(expr, "by")?;
            if maintain_order {
                for flags in [&mut nulls_last, &mut descending] {
                    if flags.len() == 1 {
                        flags.resize(by.len(), flags[0]);
                    }
                }
            }
            ExprNode::SortBy {
                expr: attr(expr, "expr")?,
                by,
                stable: maintain_order.then_some(StableSortOptions {
                    descending,
                    nulls_last,
                }),
            }
        }
        "Filter" => ExprNode::Filter {
            input: attr(expr, "input")?,
            by: attr(expr, "by")?,
        },
        "Gather" => ExprNode::Gather {
            expr: attr(expr, "expr")?,
            idx: attr(expr, "idx")?,
            scalar: super::opt_attr(expr, "scalar")?.unwrap_or(false),
        },
        "Slice" => ExprNode::Slice {
            input: attr(expr, "input")?,
            offset: attr(expr, "offset")?,
            length: attr(expr, "length")?,
        },
        "Explode" => {
            let (empty_as_null, keep_nulls) = attr::<(bool, bool)>(expr, "options")?;
            ExprNode::Explode {
                expr: attr(expr, "expr")?,
                preserves_rows: empty_as_null && keep_nulls,
                options: Some((empty_as_null, keep_nulls)),
            }
        }
        "StructEval" => {
            let variant: String = attr(expr, "variant")?;
            let with_fields = match variant.as_str() {
                "with_fields" => true,
                "select" => false,
                _ => return Ok(None),
            };
            let evaluation = expr
                .getattr("evaluation")?
                .try_iter()?
                .map(|item| {
                    let item = item?;
                    Ok(NamedExpr {
                        output_name: attr(&item, "output_name")?,
                        expr: attr(&item, "node")?,
                    })
                })
                .collect::<PyResult<Vec<_>>>()?;
            ExprNode::StructEval {
                expr: attr(expr, "expr")?,
                evaluation,
                with_fields,
            }
        }
        "Len" => ExprNode::Len,
        _ => return Ok(None),
    }))
}

fn infallible_numeric_cast(source: &str, target: &str) -> bool {
    fn integer(dtype: &str) -> Option<(bool, u8)> {
        let (signed, width) = if let Some(width) = dtype.strip_prefix("UInt") {
            (false, width)
        } else {
            (true, dtype.strip_prefix("Int")?)
        };
        let width = width.parse().ok()?;
        matches!(width, 8 | 16 | 32 | 64 | 128).then_some((signed, width))
    }
    match (integer(source), integer(target)) {
        (Some((source_signed, source_width)), Some((target_signed, target_width))) => {
            (source_signed == target_signed && source_width <= target_width)
                || (!source_signed && target_signed && source_width < target_width)
        }
        (Some(_), None) => matches!(target, "Float16" | "Float32" | "Float64"),
        (None, Some(_)) => source == "Boolean",
        (None, None) => matches!(
            (source, target),
            ("Boolean" | "Float16", "Float16" | "Float32" | "Float64")
                | ("Float32", "Float32" | "Float64")
                | ("Float64", "Float64")
        ),
    }
}

fn dtype_signature(dtype: &Object<'_>) -> PyResult<Option<String>> {
    match string(&dtype.call_method0("base_type")?)?.as_str() {
        "Boolean" | "Int8" | "Int16" | "Int32" | "Int64" | "Int128" | "UInt8" | "UInt16"
        | "UInt32" | "UInt64" | "UInt128" | "Float16" | "Float32" | "Float64" | "String"
        | "Binary" | "Null" | "Date" | "Datetime" | "Time" | "Duration" | "Decimal" => {
            Ok(Some(dtype.repr()?.extract()?))
        }
        _ => Ok(None),
    }
}

fn scalar_option(value: &Object<'_>) -> bool {
    if let Ok(float) = value.cast_exact::<PyFloat>() {
        return !float.value().is_nan();
    }
    value.is_none()
        || value.is_exact_instance_of::<PyBool>()
        || value.is_exact_instance_of::<PyInt>()
        || value.is_exact_instance_of::<PyString>()
        || value.is_exact_instance_of::<PyBytes>()
}

fn lossless_option(value: &Object<'_>) -> PyResult<bool> {
    if !value.is_exact_instance_of::<PyTuple>() && !value.is_exact_instance_of::<PyList>() {
        return Ok(scalar_option(value));
    }
    for item in value.try_iter()? {
        if !lossless_option(&item?)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn function_options(name: &str, data: &Object<'_>, expr: &Object<'_>) -> PyResult<Option<String>> {
    if name == "RangeFunction.IntRange" {
        // The step determines whether the range preserves the frame's height.
        let step: i64 = item(data, 1)?;
        let dtype = data.get_item(2)?.str()?;
        return Ok(Some(format!("{step}:{dtype}")));
    }
    // Polars 2.1/2.2 omit row encoding context and dynamic predicate settings.
    // Sampling and callbacks do not establish repeatable equality.
    if matches!(
        name,
        "ListFunction.Sample"
            | "StructFunction.MapFieldNames"
            | "row_encode_unordered"
            | "dynamic_pred"
            | "ffi_plugin"
    ) || !expr.getattr("options")?.is_none()
    {
        return Ok(None);
    }
    let Ok(tuple) = data.cast_exact::<PyTuple>() else {
        return Ok(None);
    };
    if name == "row_encode_ordered" {
        let args: Vec<ExprId> = attr(expr, "input")?;
        let options = if tuple.len() == 6
            && item::<String>(data, 3)? == "always_binary_offset"
            && tuple.get_item(4)?.is_none()
            && !item::<bool>(data, 5)?
        {
            uniform_row_order(args.len(), item(data, 1)?, item(data, 2)?)
        } else {
            None
        };
        return Ok(options.and_then(|options| serde_json::to_string(&options).ok()));
    }
    // The typed operation name is stored separately. Only compare options
    // whose Python representations retain their values. This excludes the
    // PySeries of breakpoints in bin_intervals.
    for arg in tuple.iter().skip(1) {
        if !lossless_option(&arg)? {
            return Ok(None);
        }
    }
    if matches!(
        name,
        "ListFunction.Get" | "ArrayFunction.Get" | "ListFunction.Gather"
    ) && tuple.len() == 2
    {
        return Ok(Some(
            if item::<bool>(data, 1)? {
                "null_on_oob"
            } else {
                "raise_on_oob"
            }
            .into(),
        ));
    }
    if matches!(name, "ListFunction.ToStruct" | "ArrayFunction.ToStruct") {
        if tuple.len() == 2 {
            if let Ok(fields) = tuple.get_item(1)?.extract::<Vec<String>>() {
                return Ok(serde_json::to_string(&fields).ok());
            }
        }
        return Ok(None);
    }
    if name == "ListFunction.SetOperation" && tuple.len() == 2 {
        // The analyzer uses the operation to determine which operand supplies order.
        return Ok(tuple.get_item(1)?.extract().ok());
    }
    Ok(Some(tuple.repr()?.extract()?))
}

fn uniform_row_order(
    count: usize,
    descending: Vec<bool>,
    nulls_last: Vec<bool>,
) -> Option<WindowOrderOptions> {
    let options = WindowOrderOptions {
        descending: *descending.first()?,
        nulls_last: *nulls_last.first()?,
    };
    (count > 1
        && (descending.len() == 1 || descending.len() == count)
        && (nulls_last.len() == 1 || nulls_last.len() == count)
        && descending.iter().all(|&flag| flag == options.descending)
        && nulls_last.iter().all(|&flag| flag == options.nulls_last))
    .then_some(options)
}

fn function_height(name: &str, data: &Object<'_>) -> PyResult<FunctionHeight> {
    use FunctionHeight::*;

    // The visitor emits typed built-ins, with scalar reductions and the dedicated
    // Filter, Sort, Gather, Slice and Explode nodes handled by read_expr.
    // Classify the exceptions to broadcasting here.
    let height = match name {
        "RangeFunction.IntRange"
        | "RangeFunction.DateRange"
        | "RangeFunction.DatetimeRange"
        | "RangeFunction.TimeRange"
        | "RangeFunction.LinearSpace"
        | "repeat"
        | "argwhere"
        | "arg_where" => Generating,
        "StringFunction.Strptime" if data.get_item(1)?.is_none() => Preserving,
        "fill_null_with_strategy"
            if matches!(item::<String>(data, 1)?.as_str(), "zero" | "one") =>
        {
            Elementwise
        }
        "diff" if item::<String>(data, 1)? == "drop" => Changing,
        "drop_nulls"
        | "drop_nans"
        | "unique"
        | "unique_stable"
        | "mode"
        | "value_counts"
        | "unique_counts"
        | "rle"
        | "arg_unique"
        | "reshape"
        | "gather"
        | "gather_every"
        | "slice"
        | "head"
        | "tail"
        | "concat"
        | "extend_constant"
        | "sample"
        | "sample_n"
        | "sample_frac"
        | "hist"
        | "top_k"
        | "bottom_k"
        | "top_k_by"
        | "bottom_k_by"
        | "explode"
        | "ArrayFunction.Explode"
        | "ListFunction.Explode" => Changing,
        "ffi_plugin" | "Opaque" | "map_batches" | "map_elements" => Unknown,
        "reverse"
        | "shift"
        | "shift_and_fill"
        | "diff"
        | "pct_change"
        | "qcut"
        | "bin_quantiles"
        | "bin_quantiles_uniform"
        | "bin_ranks"
        | "bin_ranks_uniform"
        | "bin_intervals_uniform"
        | "search_sorted"
        | "shuffle"
        | "fill_null_with_strategy"
        | "interpolate"
        | "interpolate_by"
        | "rank"
        | "rle_id"
        | "arg_sort"
        | "peak_min"
        | "peak_max"
        | "BooleanFunction.IsUnique"
        | "BooleanFunction.IsDuplicated"
        | "BooleanFunction.IsFirstDistinct"
        | "BooleanFunction.IsLastDistinct" => Preserving,
        _ if [
            "cum_",
            "rolling_",
            "ewm_",
            "RollingFunction.",
            "RollingFunctionBy.",
            "EwmFunction.",
        ]
        .iter()
        .any(|prefix| name.starts_with(prefix)) =>
        {
            Preserving
        }
        _ => Elementwise,
    };
    Ok(height)
}

pub(super) fn visit_children(expr: &mut ExprNode, mut visit: impl FnMut(&mut ExprId)) {
    use ExprNode::*;
    match expr {
        Column(_) | Field(_) | Element | Literal { .. } | Len | Opaque { .. } => {}
        StructEval {
            expr, evaluation, ..
        } => {
            visit(expr);
            evaluation
                .iter_mut()
                .for_each(|field| visit(&mut field.expr));
        }
        ListAgg { input, function } | ListEval { input, function } => {
            visit(input);
            visit(function);
        }
        Alias { expr, .. }
        | Inferred { expr, .. }
        | Cast { expr, .. }
        | StructField { expr, .. }
        | Sort { expr, .. }
        | Explode { expr, .. } => visit(expr),
        Agg { args, .. } | Function { args, .. } => args.iter_mut().for_each(visit),
        ConcatList { args, length_args } => args.iter_mut().chain(length_args).for_each(visit),
        ConcatArray { args, array_args } => args.iter_mut().chain(array_args).for_each(visit),
        Struct { fields } => fields.iter_mut().for_each(|field| visit(&mut field.expr)),
        BinaryExpr { left, right, .. }
        | MinMaxBy {
            expr: left,
            by: right,
            ..
        } => {
            visit(left);
            visit(right);
        }
        Ternary {
            predicate,
            truthy,
            falsy,
        } => {
            visit(predicate);
            visit(truthy);
            visit(falsy);
        }
        Window {
            function,
            partition_by,
            order_by,
            ..
        } => {
            visit(function);
            partition_by.iter_mut().chain(order_by).for_each(visit);
        }
        SortBy { expr, by, .. } => {
            visit(expr);
            by.iter_mut().for_each(visit);
        }
        TopKBy { expr, k, by } => {
            visit(expr);
            visit(k);
            by.iter_mut().for_each(visit);
        }
        Filter { input, by } => {
            visit(input);
            visit(by);
        }
        Gather { expr, idx, .. } => {
            visit(expr);
            visit(idx);
        }
        Slice {
            input,
            offset,
            length,
        } => {
            visit(input);
            visit(offset);
            visit(length);
        }
    }
}

type Operand<'a> = (Option<&'a str>, Vec<String>, Option<String>);

fn escaped_token(wrapper: &str, name: &str) -> Option<(String, String)> {
    let quoted = Value::String(name.into()).to_string();
    let raw = format!("{wrapper}(\"{name}\")");
    let escaped = format!("{wrapper}({quoted})");
    (raw != escaped).then_some((raw, escaped))
}

fn is_native_get_dtype(method: &Object<'_>) -> PyResult<bool> {
    Ok(method.is_instance_of::<pyo3::types::PyCFunction>()
        && kind(&method.getattr("__self__")?)? == "NodeTraverser"
        && attr::<String>(method, "__name__")? == "get_dtype")
}

fn with_fields_receiver_names(
    dtype: &Object<'_>,
    arg_count: usize,
    eval_names: &BTreeSet<&str>,
) -> PyResult<Option<Vec<String>>> {
    let struct_dtype = dtype.py().import("polars")?.getattr("Struct")?;
    if !dtype.is_instance(&struct_dtype)? {
        return Ok(None);
    }
    let fields: Vec<Object<'_>> = attr(dtype, "fields")?;
    if fields.len() < arg_count {
        return Ok(None);
    }
    let names: Vec<String> = fields
        .iter()
        .map(|field| attr(field, "name"))
        .collect::<PyResult<_>>()?;
    if !names[arg_count..]
        .iter()
        .all(|name| eval_names.contains(name.as_str()))
    {
        return Ok(None);
    }
    Ok(Some(names[..arg_count].to_vec()))
}

fn struct_field_map<'py>(dtype: &Object<'py>) -> PyResult<Option<BTreeMap<String, Object<'py>>>> {
    let struct_dtype = dtype.py().import("polars")?.getattr("Struct")?;
    if !dtype.is_instance(&struct_dtype)? {
        return Ok(None);
    }
    let fields: Vec<Object<'py>> = attr(dtype, "fields")?;
    let mut map = BTreeMap::new();
    for field in fields {
        map.insert(attr(&field, "name")?, field.getattr("dtype")?);
    }
    Ok(Some(map))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EvalDisplaySafety {
    Safe,
    Unverified,
    UnsafeQuote,
}

impl EvalDisplaySafety {
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::UnsafeQuote, _) | (_, Self::UnsafeQuote) => Self::UnsafeQuote,
            (Self::Unverified, _) | (_, Self::Unverified) => Self::Unverified,
            (Self::Safe, Self::Safe) => Self::Safe,
        }
    }
}

pub(super) struct SerializedEvalSafety {
    plan_wide: EvalDisplaySafety,
    by_output: BTreeMap<String, EvalDisplaySafety>,
    unnamed: EvalDisplaySafety,
}

impl SerializedEvalSafety {
    fn unverified() -> Self {
        Self {
            plan_wide: EvalDisplaySafety::Unverified,
            by_output: BTreeMap::new(),
            unnamed: EvalDisplaySafety::Unverified,
        }
    }

    fn for_output(&self, output_name: &str) -> EvalDisplaySafety {
        if !output_name.is_empty() {
            if let Some(&safety) = self.by_output.get(output_name) {
                return safety;
            }
            if self.unnamed == EvalDisplaySafety::Safe && !self.by_output.is_empty() {
                return self.plan_wide;
            }
        }
        self.plan_wide
    }
}

fn is_unsafe_display_string(s: &str) -> bool {
    s.contains('"') || s.contains('\n') || s.contains('\r') || s.ends_with('\\')
}

fn is_unsafe_field_by_name(s: &str) -> bool {
    s.contains(['(', ')', '"', '\n', '\r']) || s.ends_with('\\')
}

fn json_dtype_is_display_safe(root: &Value) -> bool {
    let mut pending = vec![root];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(map) => {
                if let Some(name) = map.get("name").and_then(Value::as_str) {
                    if is_unsafe_display_string(name) {
                        return false;
                    }
                }
                for child in map.values() {
                    if child.is_object() || child.is_array() {
                        pending.push(child);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    if item.is_object() || item.is_array() {
                        pending.push(item);
                    }
                }
            }
            _ => {}
        }
    }
    true
}

fn is_verbatim_cast_plus_string(eval: &Value) -> Option<&str> {
    let bin = eval.get("BinaryExpr")?.as_object()?;
    if bin.get("op").and_then(Value::as_str) != Some("Plus") {
        return None;
    }
    let cast = bin.get("left")?.get("Cast")?.as_object()?;
    if cast.get("expr").and_then(Value::as_str) != Some("Element") {
        return None;
    }
    let is_string_dtype = match cast.get("dtype") {
        Some(Value::String(s)) => s == "String",
        Some(Value::Object(obj)) => obj.get("Literal").and_then(Value::as_str) == Some("String"),
        _ => false,
    };
    if !is_string_dtype {
        return None;
    }
    if cast.get("options").and_then(Value::as_str) != Some("Strict") {
        return None;
    }
    let lit = bin.get("right")?.get("Literal")?.as_object()?;
    if let Some(s) = lit
        .get("Scalar")
        .and_then(|v| v.get("String"))
        .and_then(Value::as_str)
    {
        return Some(s);
    }
    if let Some(s) = lit.get("String").and_then(Value::as_str) {
        return Some(s);
    }
    None
}

fn ipc_series_display_safety(arr: &[Value], py: Python<'_>) -> PyResult<EvalDisplaySafety> {
    if arr.len() > super::preflight::DSL_BYTE_BUDGET {
        return Ok(EvalDisplaySafety::Unverified);
    }
    let mut bytes = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(byte) = item.as_u64().and_then(|n| u8::try_from(n).ok()) else {
            return Ok(EvalDisplaySafety::Unverified);
        };
        bytes.push(byte);
    }
    let py_bytes = pyo3::types::PyBytes::new(py, &bytes);
    let verdict: String = py
        .import("polars_lineage._plan_shape")?
        .call_method1("_ipc_series_display_safety", (py_bytes,))?
        .extract()?;
    Ok(match verdict.as_str() {
        "safe" => EvalDisplaySafety::Safe,
        "unsafe_quote" => EvalDisplaySafety::UnsafeQuote,
        _ => EvalDisplaySafety::Unverified,
    })
}

fn json_literal_display_safety(lit: &Value, py: Python<'_>) -> PyResult<EvalDisplaySafety> {
    let Some(obj) = lit.as_object() else {
        return Ok(EvalDisplaySafety::Safe);
    };
    let inner = obj
        .get("Scalar")
        .or_else(|| obj.get("Dyn"))
        .and_then(Value::as_object)
        .unwrap_or(obj);
    let mut verdict = EvalDisplaySafety::Safe;
    for (key, value) in inner {
        let step = match key.as_str() {
            "String" | "Str" => match value.as_str() {
                Some(s) if is_unsafe_display_string(s) => EvalDisplaySafety::UnsafeQuote,
                Some(_) => EvalDisplaySafety::Safe,
                None => EvalDisplaySafety::Unverified,
            },
            "Binary" => {
                let Some(arr) = value.as_array() else {
                    return Ok(EvalDisplaySafety::Unverified);
                };
                let mut last_byte = None;
                for item in arr {
                    let Some(byte) = item.as_u64().and_then(|n| u8::try_from(n).ok()) else {
                        return Ok(EvalDisplaySafety::Unverified);
                    };
                    if matches!(byte, b'"' | b'\n' | b'\r') {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    last_byte = Some(byte);
                }
                if last_byte == Some(b'\\') {
                    EvalDisplaySafety::UnsafeQuote
                } else {
                    EvalDisplaySafety::Safe
                }
            }
            "Struct" => {
                // Polars serializes Struct scalars as `[[field_name, field_scalar], ...]`.
                let Some(entries) = value.as_array() else {
                    return Ok(EvalDisplaySafety::Unverified);
                };
                let mut struct_verdict = EvalDisplaySafety::Safe;
                for entry in entries {
                    let Some(pair) = entry.as_array() else {
                        struct_verdict = struct_verdict.merge(EvalDisplaySafety::Unverified);
                        continue;
                    };
                    let [Value::String(name), field_val] = pair.as_slice() else {
                        struct_verdict = struct_verdict.merge(EvalDisplaySafety::Unverified);
                        continue;
                    };
                    if is_unsafe_display_string(name) {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    struct_verdict =
                        struct_verdict.merge(json_literal_display_safety(field_val, py)?);
                    if struct_verdict == EvalDisplaySafety::UnsafeQuote {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                }
                struct_verdict
            }
            "List" | "Array" | "Series" => {
                let Some(arr) = value.as_array() else {
                    return Ok(EvalDisplaySafety::Unverified);
                };
                ipc_series_display_safety(arr, py)?
            }
            _ => EvalDisplaySafety::Safe,
        };
        verdict = verdict.merge(step);
        if verdict == EvalDisplaySafety::UnsafeQuote {
            return Ok(EvalDisplaySafety::UnsafeQuote);
        }
    }
    Ok(verdict)
}

fn json_eval_subtree_safety(
    root: &Value,
    py: Python<'_>,
    allow_verbatim_str_plus: bool,
) -> PyResult<EvalDisplaySafety> {
    let mut verdict = EvalDisplaySafety::Safe;
    let mut pending = vec![(root, allow_verbatim_str_plus)];
    while let Some((value, allow_verbatim)) = pending.pop() {
        if allow_verbatim {
            if let Some(s) = is_verbatim_cast_plus_string(value) {
                if s.contains("\")") {
                    return Ok(EvalDisplaySafety::UnsafeQuote);
                }
                continue;
            }
        }
        match value {
            Value::Object(map) => {
                if let Some(eval_obj) = map.get("Eval").and_then(Value::as_object) {
                    if let Some(expr) = eval_obj.get("expr") {
                        pending.push((expr, false));
                    }
                    if let Some(evaluation) = eval_obj.get("evaluation") {
                        pending.push((evaluation, true));
                    }
                    continue;
                }
                if let Some(alias) = map.get("Alias").and_then(Value::as_array) {
                    if let [inner, Value::String(name)] = alias.as_slice() {
                        if is_unsafe_display_string(name) {
                            return Ok(EvalDisplaySafety::UnsafeQuote);
                        }
                        pending.push((inner, false));
                        continue;
                    }
                }
                if let Some(field) = map.get("Field") {
                    match field {
                        Value::String(name) if is_unsafe_display_string(name) => {
                            return Ok(EvalDisplaySafety::UnsafeQuote);
                        }
                        Value::Array(names) => {
                            for item in names {
                                if item.as_str().is_some_and(is_unsafe_display_string) {
                                    return Ok(EvalDisplaySafety::UnsafeQuote);
                                }
                            }
                        }
                        _ => {}
                    }
                    continue;
                }
                if let Some(name) = map.get("FieldByName").and_then(Value::as_str) {
                    if is_unsafe_field_by_name(name) {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    continue;
                }
                if let Some(names) = map
                    .get("ByName")
                    .and_then(|v| v.get("names"))
                    .and_then(Value::as_array)
                {
                    for item in names {
                        if item.as_str().is_some_and(is_unsafe_display_string) {
                            return Ok(EvalDisplaySafety::UnsafeQuote);
                        }
                    }
                }
                if let Some(lit) = map.get("Literal") {
                    verdict = verdict.merge(json_literal_display_safety(lit, py)?);
                    if verdict == EvalDisplaySafety::UnsafeQuote {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    continue;
                }
                if map.contains_key("Column") {
                    continue;
                }
                for (key, child) in map {
                    // `DataTypeExpr` fields (e.g. `Cast.dtype`) also use a `"Literal"` wrapper
                    // such as `{"Literal": {"List": "Int64"}}`; validate any embedded struct
                    // field names without mistaking them for `Expr::Literal` payloads.
                    if matches!(key.as_str(), "dtype" | "return_dtype") {
                        if !json_dtype_is_display_safe(child) {
                            return Ok(EvalDisplaySafety::UnsafeQuote);
                        }
                        continue;
                    }
                    if child.is_object() || child.is_array() {
                        pending.push((child, false));
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    if item.is_object() || item.is_array() {
                        pending.push((item, false));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(verdict)
}

fn json_expr_eval_safety(expr: &Value, py: Python<'_>) -> PyResult<EvalDisplaySafety> {
    let mut verdict = EvalDisplaySafety::Safe;
    let mut pending = vec![expr];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(obj) => {
                if let Some(eval_obj) = obj.get("Eval").and_then(Value::as_object) {
                    if let Some(recv) = eval_obj.get("expr") {
                        verdict = verdict.merge(json_eval_subtree_safety(recv, py, false)?);
                    }
                    if let Some(evaluation) = eval_obj.get("evaluation") {
                        verdict = verdict.merge(json_eval_subtree_safety(evaluation, py, true)?);
                    }
                    if verdict == EvalDisplaySafety::UnsafeQuote {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    continue;
                }
                if let Some(list_agg) = obj.get("ListAgg") {
                    verdict = verdict.merge(json_eval_subtree_safety(list_agg, py, false)?);
                    if verdict == EvalDisplaySafety::UnsafeQuote {
                        return Ok(EvalDisplaySafety::UnsafeQuote);
                    }
                    continue;
                }
                for child in obj.values() {
                    if child.is_object() || child.is_array() {
                        pending.push(child);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    if item.is_object() || item.is_array() {
                        pending.push(item);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(verdict)
}

fn json_expr_output_name(mut value: &Value) -> Option<&str> {
    for _ in 0..64 {
        let obj = value.as_object()?;
        if let Some(name) = obj
            .get("Alias")
            .and_then(Value::as_array)
            .and_then(|arr| arr.get(1))
            .and_then(Value::as_str)
        {
            return Some(name);
        }
        if let Some(name) = obj.get("Column").and_then(Value::as_str) {
            return Some(name);
        }
        if let Some(inner) = obj
            .get("Eval")
            .and_then(|v| v.get("expr"))
            .or_else(|| obj.get("Cast").and_then(|v| v.get("expr")))
            .or_else(|| obj.get("Filter").and_then(|v| v.get("input")))
            .or_else(|| obj.get("Sort").and_then(|v| v.get("expr")))
            .or_else(|| obj.get("SortBy").and_then(|v| v.get("expr")))
            .or_else(|| obj.get("Slice").and_then(|v| v.get("input")))
            .or_else(|| obj.get("BinaryExpr").and_then(|v| v.get("left")))
            .or_else(|| obj.get("Ternary").and_then(|v| v.get("truthy")))
            .or_else(|| obj.get("StructEval").and_then(|v| v.get("expr")))
            .or_else(|| {
                obj.get("Function")
                    .and_then(|v| v.get("input"))
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
            })
            .or_else(|| {
                obj.get("Agg")
                    .and_then(Value::as_object)
                    .and_then(|m| m.values().next())
            })
        {
            value = inner;
            continue;
        }
        return None;
    }
    None
}

fn collect_serialized_eval_safety(plan: &Value, py: Python<'_>) -> PyResult<SerializedEvalSafety> {
    let mut plan_wide = EvalDisplaySafety::Safe;
    let mut by_output: BTreeMap<String, EvalDisplaySafety> = BTreeMap::new();
    let mut unnamed = EvalDisplaySafety::Safe;
    let mut pending = vec![plan];
    while let Some(value) = pending.pop() {
        let Some(obj) = value.as_object() else {
            if let Some(items) = value.as_array() {
                for item in items {
                    if item.is_object() || item.is_array() {
                        pending.push(item);
                    }
                }
            }
            continue;
        };
        let mut handled_expr_list = false;
        for (op_key, op_val) in obj {
            let Some(op_obj) = op_val.as_object() else {
                continue;
            };
            let expr_keys: &[&str] = match op_key.as_str() {
                "Select" => &["expr"],
                "HStack" => &["exprs"],
                "GroupBy" => &["aggs", "keys"],
                _ => &[],
            };
            if !expr_keys.is_empty() {
                handled_expr_list = true;
                for (child_key, child_val) in op_obj {
                    if expr_keys.contains(&child_key.as_str()) {
                        if let Some(exprs) = child_val.as_array() {
                            for expr in exprs {
                                let safety = json_expr_eval_safety(expr, py)?;
                                plan_wide = plan_wide.merge(safety);
                                if let Some(name) = json_expr_output_name(expr) {
                                    let entry = by_output
                                        .entry(name.to_owned())
                                        .or_insert(EvalDisplaySafety::Safe);
                                    *entry = entry.merge(safety);
                                } else {
                                    unnamed = unnamed.merge(safety);
                                }
                            }
                        }
                    } else if child_val.is_object() || child_val.is_array() {
                        pending.push(child_val);
                    }
                }
            }
        }
        if handled_expr_list {
            continue;
        }
        if let Some(eval_obj) = obj.get("Eval").and_then(Value::as_object) {
            let mut safety = EvalDisplaySafety::Safe;
            if let Some(expr) = eval_obj.get("expr") {
                safety = safety.merge(json_eval_subtree_safety(expr, py, false)?);
            }
            if let Some(evaluation) = eval_obj.get("evaluation") {
                safety = safety.merge(json_eval_subtree_safety(evaluation, py, true)?);
            }
            plan_wide = plan_wide.merge(safety);
            unnamed = unnamed.merge(safety);
            continue;
        }
        if let Some(list_agg) = obj.get("ListAgg") {
            let safety = json_eval_subtree_safety(list_agg, py, false)?;
            plan_wide = plan_wide.merge(safety);
            unnamed = unnamed.merge(safety);
            continue;
        }
        for child in obj.values() {
            if child.is_object() || child.is_array() {
                pending.push(child);
            }
        }
    }
    Ok(SerializedEvalSafety {
        plan_wide,
        by_output,
        unnamed,
    })
}

fn display_has_no_unverified_strings(display: &str, scope: &[FieldSchema]) -> bool {
    if display.contains("\\\"") || display.contains(['\n', '\r']) {
        return false;
    }
    let known_cols: BTreeSet<&str> = scope.iter().map(|field| field.name.as_str()).collect();
    let mut known_fields = BTreeSet::new();
    let mut stack: Vec<&FieldSchema> = scope.iter().collect();
    while let Some(field) = stack.pop() {
        if field.children.is_empty() {
            let mut nested = Vec::new();
            collect_dtype_struct_field_names(&field.dtype, &mut nested);
            for name in nested {
                if !is_unsafe_field_by_name(&name) {
                    known_fields.insert(name);
                }
            }
        }
        for child in &field.children {
            if !is_unsafe_field_by_name(&child.name) {
                known_fields.insert(child.name.clone());
            }
            stack.push(child);
        }
    }

    let mut rest = display;
    while let Some(pos) = rest.find('"') {
        let before = &rest[..pos];
        let is_col = before.ends_with("col(");
        let is_field = before.ends_with("field(");
        if !is_col && !is_field {
            return false;
        }
        let Some((name, len)) = quoted(&rest[pos..]) else {
            return false;
        };
        let after = &rest[pos + len..];
        if !after.starts_with(')') {
            return false;
        }
        if is_col && !known_cols.contains(name.as_str()) {
            return false;
        }
        if is_field && !known_fields.contains(name.as_str()) {
            return false;
        }
        rest = &after[1..];
    }

    let mut fbn = display;
    while let Some(pos) = fbn.find("field_by_name(") {
        let after = &fbn[pos + "field_by_name(".len()..];
        let Some(end) = after.find(")()") else {
            return false;
        };
        let raw_name = &after[..end];
        if is_unsafe_field_by_name(raw_name) || !known_fields.contains(raw_name) {
            return false;
        }
        fbn = &after[end + 3..];
    }
    true
}

fn collect_json_struct_evals(plan: &Value) -> Vec<Value> {
    let mut found = Vec::new();
    let mut pending = vec![plan];
    while let Some(value) = pending.pop() {
        if let Some(se) = value.get("StructEval") {
            found.push(se.clone());
        }
        match value {
            Value::Object(obj) => pending.extend(obj.values()),
            Value::Array(items) => pending.extend(
                items
                    .iter()
                    .filter(|item| item.is_object() || item.is_array()),
            ),
            _ => {}
        }
    }
    found
}

fn multi_field_expansion(expr: &Value) -> Option<Vec<Option<usize>>> {
    let mut width: Option<usize> = None;
    let mut pending = vec![expr];
    while let Some(value) = pending.pop() {
        if let Some(names) = value.get("Field").and_then(Value::as_array) {
            if names.is_empty() {
                return None;
            }
            if names.len() > 1 {
                match width {
                    None => width = Some(names.len()),
                    Some(prev) if prev == names.len() => {}
                    Some(_) => return None,
                }
            }
            continue;
        }
        if let Some(se) = value.get("StructEval") {
            // Only the receiver belongs to the enclosing StructEval scope.
            if let Some(recv) = se.get("expr") {
                pending.push(recv);
            }
            continue;
        }
        match value {
            Value::Object(obj) => pending.extend(obj.values()),
            Value::Array(items) => pending.extend(
                items
                    .iter()
                    .filter(|item| item.is_object() || item.is_array()),
            ),
            _ => {}
        }
    }
    Some(match width {
        None => vec![None],
        Some(len) => (0..len).map(Some).collect(),
    })
}

fn normalize_ident(name: &str) -> String {
    name.chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn ir_function_leaf(head: &str) -> Option<String> {
    let leaf = head.rsplit('.').next()?;
    let norm = normalize_ident(leaf);
    (!norm.is_empty()).then_some(norm)
}

fn json_function_leaf(value: &Value) -> Option<String> {
    let mut current = value;
    for _ in 0..8 {
        match current {
            Value::String(s) => {
                let norm = normalize_ident(s);
                return (!norm.is_empty()).then_some(norm);
            }
            Value::Object(map) if map.len() == 1 => {
                let (key, inner) = map.iter().next()?;
                if inner.is_string() || inner.as_object().is_some_and(|m| m.len() == 1) {
                    current = inner;
                } else {
                    let norm = normalize_ident(key);
                    return (!norm.is_empty()).then_some(norm);
                }
            }
            _ => return None,
        }
    }
    None
}

fn collect_dtype_struct_field_names(dtype: &str, out: &mut Vec<String>) {
    if let Some(inner) = strip_container_dtype(dtype) {
        collect_dtype_struct_field_names(&inner, out);
        return;
    }
    if let Some(fields) = parse_display_struct_fields(dtype) {
        for (name, child_dtype) in fields {
            out.push(name);
            collect_dtype_struct_field_names(child_dtype, out);
        }
    }
}

fn strip_container_dtype(dtype: &str) -> Option<String> {
    if let Some(inner) = dtype.strip_prefix("List(") {
        return inner.strip_suffix(')').map(str::to_owned);
    }
    let inner = dtype.strip_prefix("Array(")?.strip_suffix(')')?;
    if let Some((elem, shape)) = inner.rsplit_once(", shape=(") {
        let dims: Vec<&str> = shape
            .strip_suffix(')')?
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .collect();
        return match dims.as_slice() {
            [_] => Some(elem.to_owned()),
            [_, d1] => Some(format!("Array({elem}, {d1})")),
            [_, rest @ ..] if !rest.is_empty() => {
                Some(format!("Array({elem}, shape=({}))", rest.join(", ")))
            }
            _ => None,
        };
    }
    inner.rsplit_once(", ").map(|(t, _)| t.to_owned())
}

fn parse_display_struct_fields(dtype: &str) -> Option<Vec<(String, &str)>> {
    let fields = dtype.strip_prefix("Struct({")?.strip_suffix("})")?;
    if fields.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut nesting = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut parts = fields.split(move |ch| {
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == delimiter {
                quote = None;
            }
        } else {
            match ch {
                '\'' | '"' => quote = Some(ch),
                '(' | '[' | '{' => nesting += 1,
                ')' | ']' | '}' => nesting = nesting.saturating_sub(1),
                ',' | ':' if nesting == 0 => return true,
                _ => {}
            }
        }
        false
    });
    let mut out = Vec::new();
    while let Some(raw_name) = parts.next() {
        let name_tok = raw_name.trim();
        let child_dtype = parts.next()?.trim();
        let decoded = decode_dtype_field_name(name_tok)?;
        out.push((decoded, child_dtype));
    }
    Some(out)
}

fn decode_dtype_field_name(quoted_name: &str) -> Option<String> {
    let quote = quoted_name.chars().next()?;
    if !matches!(quote, '\'' | '"') {
        return None;
    }
    let mut chars = quoted_name
        .strip_prefix(quote)?
        .strip_suffix(quote)?
        .chars();
    let mut result = String::new();
    while let Some(ch) = chars.next() {
        result.push(if ch != '\\' {
            ch
        } else {
            match chars.next()? {
                esc @ ('\\' | '\'' | '"') => esc,
                'n' => '\n',
                't' => '\t',
                'r' => '\r',
                '0' => '\0',
                esc @ ('x' | 'u' | 'U') => {
                    let hex = if esc == 'u' && chars.as_str().starts_with('{') {
                        chars.next();
                        let (digits, rest) = chars.as_str().split_once('}')?;
                        chars = rest.chars();
                        digits
                    } else {
                        let len = match esc {
                            'x' => 2,
                            'u' => 4,
                            _ => 8,
                        };
                        let digits = chars.as_str().get(..len)?;
                        chars = chars.as_str()[len..].chars();
                        digits
                    };
                    char::from_u32(u32::from_str_radix(hex, 16).ok()?)?
                }
                _ => return None,
            }
        });
    }
    Some(result)
}

fn collect_struct_field_tokens(field: &FieldSchema, tokens: &mut BTreeSet<(String, String)>) {
    let mut stack = vec![field];
    while let Some(current) = stack.pop() {
        if current.children.is_empty() {
            let mut nested = Vec::new();
            collect_dtype_struct_field_names(&current.dtype, &mut nested);
            for name in nested {
                if !name.contains("\")") && !name.contains(['\n', '\r']) {
                    if let Some(token) = escaped_token("field", &name) {
                        tokens.insert(token);
                    }
                }
            }
        }
        for child in &current.children {
            if !child.name.contains("\")") && !child.name.contains(['\n', '\r']) {
                if let Some(token) = escaped_token("field", &child.name) {
                    tokens.insert(token);
                }
            }
            stack.push(child);
        }
    }
}

fn has_ambiguous_struct_field(scope: &[FieldSchema], plan: &str) -> bool {
    let mut stack: Vec<&FieldSchema> = scope.iter().collect();
    let mut names = Vec::new();
    while let Some(field) = stack.pop() {
        if field.children.is_empty() {
            collect_dtype_struct_field_names(&field.dtype, &mut names);
        }
        for child in &field.children {
            names.push(child.name.clone());
            stack.push(child);
        }
    }
    for name in names {
        if (name.contains("\")") || name.contains(['\n', '\r']))
            && (plan.contains(&format!("field(\"{name}\")"))
                || plan.contains(&format!("field_by_name({name})")))
        {
            return true;
        }
        if name.contains(['(', ')', '"', '\n', '\r'])
            && plan.contains(&format!("field_by_name({name})"))
        {
            return true;
        }
    }
    // Also reject dynamically created struct field names containing quotes,
    // parens, newlines, or trailing backslashes inside `field_by_name(...)()`.
    let mut rest = plan;
    while let Some(pos) = rest.find("field_by_name(") {
        let after = &rest[pos + "field_by_name(".len()..];
        let Some(end) = after.find(")()") else {
            return true;
        };
        let raw_name = &after[..end];
        if raw_name.contains(['(', ')', '"', '\n', '\r']) || raw_name.ends_with('\\') {
            return true;
        }
        rest = &after[end + 3..];
    }
    false
}

fn explained_operands<'a>(
    plan: &str,
    explain_scope: ExplainScope,
    (source_tags, display_tokens): DisplayContext<'_>,
    output_name: &str,
    markers: &'a [&'a str],
    scope: &[FieldSchema],
    (count, whole_expression): (usize, bool),
) -> Option<Vec<Operand<'a>>> {
    if matches!(explain_scope, ExplainScope::PartitionKey) {
        return None;
    }
    // Raw names can spell multiple valid expression tokens in the plan display.
    // In this case even the set of referenced columns is ambiguous.
    if markers.contains(&".list.eval(")
        && scope.iter().any(|field| {
            field.name.contains("\")") && plan.contains(&format!("col(\"{}\")", field.name))
        })
    {
        return None;
    }
    if has_ambiguous_struct_field(scope, plan) {
        return None;
    }
    // Column and alias names appear verbatim in the display. Match original
    // tokens only: a JSON-escaped newline may itself spell another column.
    let tokens: Vec<_> = scope
        .iter()
        .map(|field| ("col", field.name.as_str()))
        .chain(std::iter::once((".alias", output_name)))
        .filter_map(|(wrapper, name)| escaped_token(wrapper, name))
        .collect();
    let mut expressions = String::with_capacity(plan.len());
    let mut rest = plan;
    while let Some(pos) = rest.find(['c', 'f', '.', 'D']) {
        expressions.push_str(&rest[..pos]);
        rest = &rest[pos..];
        if let Some((raw, escaped)) = tokens
            .iter()
            .chain(display_tokens)
            .filter(|(raw, _)| rest.starts_with(raw))
            .max_by_key(|(raw, _)| raw.len())
        {
            expressions.push_str(escaped);
            rest = &rest[raw.len()..];
        } else {
            expressions.push_str(&rest[..1]);
            rest = &rest[1..];
        }
    }
    expressions.push_str(rest);
    expressions.push('\n');

    let mut recovered: Option<Vec<Operand<'a>>> = None;
    let lines = expression_lines(&expressions, source_tags)?;
    let scoped_line = if let ExplainScope::Operator {
        label,
        ordinal,
        expected,
    } = explain_scope
    {
        let mut matching = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| line.starts_with(label));
        // Raw scan paths can themselves contain closing brackets and operator
        // headers. Trust the ordinal only if the visitor confirms the count.
        if matching.clone().count() != expected {
            return None;
        }
        let (index, line) = matching.nth(ordinal)?;
        if matches!(label, "WITH_COLUMNS:" | "AGGREGATE") {
            Some(*lines.get(index + 1)?)
        } else {
            Some(*line)
        }
    } else {
        None
    };
    let lines = scoped_line
        .as_ref()
        .map_or(lines.as_slice(), std::slice::from_ref);
    for line in lines {
        let candidates = if let Some(list) = line
            .strip_prefix("SELECT [")
            .or_else(|| line.strip_prefix("SORT BY ["))
            .or_else(|| line.strip_prefix("LEFT PLAN ON: ["))
            .or_else(|| line.strip_prefix("RIGHT PLAN ON: ["))
            .or_else(|| line.strip_prefix('['))
        {
            let (mut args, rest) = split_expressions(list);
            if let Some(keys) = rest.trim_start().strip_prefix("BY [") {
                args.extend(split_expressions(keys).0);
            }
            args
        } else if let Some(predicate) = line
            .strip_prefix("FILTER ")
            .or_else(|| line.strip_prefix("SELECTION: "))
        {
            vec![predicate]
        } else {
            continue;
        };

        for candidate in candidates {
            if !markers.is_empty() && !markers.iter().any(|marker| candidate.contains(marker)) {
                continue;
            }
            let columns = named_columns(candidate);
            let alias = punctuation(candidate)
                .filter(|&(i, ch)| ch == '.' && candidate[i..].starts_with(".alias("))
                .last()
                .map(|(i, _)| (&candidate[..i], &candidate[i + 7..]))
                .and_then(|(receiver, alias)| {
                    let (name, end) = quoted(alias)?;
                    (&alias[end..] == ")").then_some((receiver, name))
                });
            let matches = alias.as_ref().map(|(_, name)| name.as_str()).or_else(|| {
                if candidate.starts_with("len()") {
                    Some("len")
                } else if output_name == "literal" && columns.is_empty() {
                    Some("literal")
                } else {
                    columns.first().map(String::as_str)
                }
            });
            // A scoped Filter has exactly one predicate. Its first column
            // need not supply the output name (e.g. a leading literal).
            let scoped_filter = scoped_line.is_some() && line.starts_with("FILTER ");
            if (!scoped_filter && matches != Some(output_name))
                || columns
                    .iter()
                    .any(|name| !scope.iter().any(|field| field.name == *name))
            {
                continue;
            }
            let expression = alias.as_ref().map_or(candidate, |(receiver, _)| receiver);
            let mut operands = opaque_operands(expression, markers);
            if operands.len() != count {
                operands = vec![(None, columns, None); count];
            } else if whole_expression && markers.contains(&".list.agg(") {
                // The visitor stopped at the root. Only a complete call can
                // describe that node, even if there is a nested list marker.
                let (marker, _, display) = &operands[0];
                if display.as_deref() != Some(expression) {
                    operands[0] = (*marker, columns, None);
                }
            }
            if let Some(existing) = &mut recovered {
                for ((marker, columns, display), (new_marker, new_columns, new_display)) in
                    existing.iter_mut().zip(operands)
                {
                    if *marker != new_marker {
                        *marker = None;
                    }
                    if *display != new_display {
                        *display = None;
                    }
                    columns.extend(new_columns);
                }
            } else {
                recovered = Some(operands);
            }
        }
    }
    if let Some(operands) = &mut recovered {
        for (_, columns, _) in operands {
            columns.sort_unstable();
            columns.dedup();
        }
    }
    recovered
}

fn expression_lines<'a>(
    plan: &'a str,
    source_tags: &BTreeMap<u128, SourceTag>,
) -> Option<Vec<&'a str>> {
    let mut depth = None;
    let mut lines = Vec::new();
    let mut start = 0;
    let mut brackets = 0usize;
    // The terminal newline is visible to the lexer only outside a quoted string.
    for (end, ch) in punctuation(plan) {
        match ch {
            '[' => brackets += 1,
            ']' => brackets = brackets.checked_sub(1)?,
            '\n' if brackets == 0 => {}
            _ => continue,
        }
        if ch != '\n' {
            continue;
        }
        let line = &plan[start..end];
        start = end + 1;
        let trimmed = line.trim();
        let indent = line.len() - line.trim_start().len();
        if depth.is_some_and(|depth| indent > depth) {
            continue;
        }
        depth = None;
        if let Some(cache) = trimmed
            .strip_prefix("CACHE[id: ")
            .and_then(|text| text.strip_suffix(']'))
        {
            if let Ok(cache) = uuid::Uuid::parse_str(cache) {
                if source_tags.contains_key(&cache.as_u128()) {
                    depth = Some(indent);
                }
            }
        }
        lines.push(trimmed);
    }
    (start == plan.len()).then_some(lines)
}

/// Visit punctuation outside quoted strings and keep track of nesting depth.
fn punctuation(expr: &str) -> impl Iterator<Item = (usize, char)> + '_ {
    let mut in_string = false;
    let mut escaped = false;
    let mut verbatim_eval_literal = false;
    expr.char_indices().filter(move |&(pos, ch)| {
        if in_string {
            if verbatim_eval_literal {
                if ch == '"' && expr[pos + 1..].starts_with(')') {
                    in_string = false;
                }
            } else if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            return false;
        }
        if ch == '"' {
            // describe_plan prints this literal verbatim, including a raw quote
            // immediately before a newline. Column and alias tokens use escapes.
            verbatim_eval_literal = expr[..pos].ends_with("element().strict_cast(String) + ");
            in_string = true;
            return false;
        }
        true
    })
}

/// Split only the top level of a Polars expression list. Function arguments and
/// quoted strings can both contain commas, brackets and column-like text.
fn split_expressions(list: &str) -> (Vec<&str>, &str) {
    let mut depth = 0_usize;
    let mut start = 0;
    let mut parts = Vec::new();
    for (pos, ch) in punctuation(list) {
        match ch {
            '[' | '(' | '{' => depth += 1,
            ']' if depth == 0 => {
                parts.push(list[start..pos].trim());
                return (parts, &list[pos + 1..]);
            }
            ']' | ')' | '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(list[start..pos].trim());
                start = pos + 1;
            }
            _ => {}
        }
    }
    parts.push(list[start..].trim());
    (parts, "")
}

fn opaque_operands<'a>(expr: &str, markers: &'a [&'a str]) -> Vec<Operand<'a>> {
    let mut starts = vec![0];
    let mut calls = Vec::new();
    for (pos, ch) in punctuation(expr) {
        match ch {
            '.' => {
                if let Some(&marker) = markers
                    .iter()
                    .find(|&&marker| expr[pos..].starts_with(marker))
                {
                    calls.push((starts.len(), *starts.last().unwrap(), pos, marker, None));
                }
            }
            '[' | '(' | '{' => starts.push(pos + 1),
            ']' | ')' | '}' if starts.len() > 1 => {
                starts.pop();
                if let Some(call) = calls.iter_mut().rev().find(|call| {
                    call.4.is_none() && call.0 == starts.len() && pos >= call.2 + call.3.len()
                }) {
                    call.4 = Some(pos + 1);
                }
            }
            ',' | ' ' | '\t' => *starts.last_mut().unwrap() = pos + 1,
            _ => {}
        }
    }
    if markers.contains(&".list.agg(") {
        // The visitor stops at the outer evaluation. Its display can contain
        // more evaluations in the receiver or body of that same operand.
        calls.sort_by_key(|&(_, start, _, _, end)| (start, std::cmp::Reverse(end)));
        let mut covered_until = 0;
        calls.retain(|&(_, start, pos, _, end)| {
            if pos < covered_until {
                return false;
            }
            covered_until = end.unwrap_or(start);
            true
        });
    }
    calls
        .into_iter()
        .map(|(_, start, marker_pos, marker, end)| {
            let display = end.map(|end| &expr[start..end]);
            let recover = matches!(
                marker,
                ".cat."
                    | ".bin."
                    | ".row_encode("
                    | ".list.eval("
                    | ".list.agg("
                    | ".array.eval("
                    | ".arr.eval("
                    | ".array.agg("
                    | ".arr.agg("
            );
            (
                Some(marker),
                named_columns(display.unwrap_or(&expr[start..marker_pos])),
                display.filter(|_| recover).map(str::to_owned),
            )
        })
        .collect()
}

fn displayed_column(display: &str) -> Option<String> {
    let (name, end) = quoted(display.strip_prefix("col(")?)?;
    (display.get(4 + end..) == Some(")")).then_some(name)
}

// The visitor stops at Eval on both supported Polars versions. Reconstruct
// complete list/array eval and agg expressions into typed IR nodes when every
// receiver and body sub-expression parses unambiguously without opaque fallback.
fn recover_list_eval_exact(
    display: &str,
    scope: &[FieldSchema],
    nodes: &mut Vec<ExprNode>,
) -> Option<ExprId> {
    let mut parser = DisplayParser { scope, nodes };
    let (root, _) = parser.parse(display, ParseScope::root(), 0)?;
    // Only promote expressions whose outermost node is a list/array eval/agg
    // (or a unique/reverse lowering of one).
    let is_list_eval_root = match parser.nodes.get(root) {
        Some(ExprNode::ListEval { .. } | ExprNode::ListAgg { .. }) => true,
        Some(ExprNode::Function { name, .. }) => matches!(
            name.as_str(),
            "ListFunction.Unique"
                | "ListFunction.Unique(stable)"
                | "ArrayFunction.Unique"
                | "ArrayFunction.Unique(stable)"
        ),
        _ => false,
    };
    if is_list_eval_root {
        Some(root)
    } else {
        None
    }
}

#[derive(Clone)]
struct ParseScope {
    allow_element: bool,
    allow_field: bool,
    requires_list: bool,
    element_dtype: Option<String>,
    struct_fields: Option<Vec<(String, String)>>,
}

impl ParseScope {
    fn root() -> Self {
        Self {
            allow_element: false,
            allow_field: false,
            requires_list: false,
            element_dtype: None,
            struct_fields: None,
        }
    }

    fn list_body(element_dtype: Option<String>) -> Self {
        let struct_fields = element_dtype
            .as_deref()
            .and_then(parse_display_struct_fields)
            .map(|fields| fields.into_iter().map(|(k, v)| (k, v.to_owned())).collect());
        Self {
            allow_element: true,
            allow_field: false,
            requires_list: false,
            element_dtype,
            struct_fields,
        }
    }

    fn struct_body(&self, recv_dtype: Option<&str>) -> Self {
        let struct_fields = recv_dtype
            .and_then(parse_display_struct_fields)
            .map(|fields| fields.into_iter().map(|(k, v)| (k, v.to_owned())).collect());
        Self {
            allow_element: self.allow_element,
            allow_field: true,
            requires_list: false,
            element_dtype: self.element_dtype.clone(),
            struct_fields,
        }
    }

    fn with_requires_list(&self, requires_list: bool) -> Self {
        let mut next = self.clone();
        next.requires_list = requires_list;
        next
    }
}

struct DisplayParser<'a> {
    scope: &'a [FieldSchema],
    nodes: &'a mut Vec<ExprNode>,
}

impl<'a> DisplayParser<'a> {
    fn push(&mut self, node: ExprNode) -> ExprId {
        let id = self.nodes.len();
        self.nodes.push(node);
        id
    }

    fn parse(
        &mut self,
        display: &str,
        ctx: ParseScope,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        if depth >= 64 {
            return None;
        }
        let display = display.trim();
        if display.is_empty() {
            return None;
        }

        // 1. Atoms & literals
        if display == "len()" {
            return Some((self.push(ExprNode::Len), Some("UInt32".into())));
        }
        if display == "element()" {
            if !ctx.allow_element {
                return None;
            }
            return Some((self.push(ExprNode::Element), ctx.element_dtype));
        }
        if let Some(name) = displayed_column(display) {
            // Polars forbids outer `col(...)` inside list/array eval bodies.
            if ctx.allow_element {
                return None;
            }
            let field = self.scope.iter().find(|field| field.name == name)?;
            return Some((self.push(ExprNode::Column(name)), Some(field.dtype.clone())));
        }
        if let Some(name) = displayed_field(display) {
            if !ctx.allow_field {
                return None;
            }
            let dtype = ctx.struct_fields.as_ref().and_then(|fields| {
                fields
                    .iter()
                    .find(|(k, _)| k == &name)
                    .map(|(_, v)| v.clone())
            });
            return Some((self.push(ExprNode::Field(name)), dtype));
        }
        if display == "Series" {
            let id = self.push(ExprNode::Literal {
                value: display.into(),
                dtype: String::new(),
                is_series: true,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            });
            return Some((id, None));
        }
        if display == "null" {
            let id = self.push(ExprNode::Literal {
                value: "None".into(),
                dtype: "Null".into(),
                is_series: false,
                known_len: None,
                non_null: Some(false),
                all_null: false,
            });
            return Some((id, Some("Null".into())));
        }
        if display == "[]" {
            let id = self.push(ExprNode::Literal {
                value: "[]".into(),
                dtype: "List(Null)".into(),
                is_series: false,
                known_len: Some(0),
                non_null: Some(true),
                all_null: false,
            });
            return Some((id, Some("List(Null)".into())));
        }
        if let Some((len, dtype)) = parse_list_literal(display) {
            let id = self.push(ExprNode::Literal {
                value: display.into(),
                dtype: dtype.clone(),
                is_series: false,
                known_len: Some(len),
                non_null: Some(true),
                all_null: false,
            });
            return Some((id, Some(dtype)));
        }
        if is_display_scalar(display) {
            let dtype = displayed_literal_dtype(display);
            let raw_value = display
                .strip_prefix("dyn ")
                .and_then(|typed| typed.split_once(": "))
                .map_or(display, |(_, value)| value);
            let is_null = raw_value == "null";
            let id = self.push(ExprNode::Literal {
                value: raw_value.into(),
                dtype: dtype.into(),
                is_series: false,
                known_len: None,
                non_null: Some(!is_null),
                all_null: is_null,
            });
            return Some((id, (!dtype.is_empty()).then(|| dtype.into())));
        }

        // 2. Binary expressions (evaluated before postfix calls so `a.b() == "x"` splits at `==`)
        if let Some((left, op, right)) = displayed_binary(display) {
            let (left_id, left_ty) = self.parse(left, ctx.clone(), depth + 1)?;
            let (right_id, right_ty) = self.parse(right, ctx, depth + 1)?;
            let dtype = match op {
                "Eq" | "NotEq" | "EqValidity" | "NotEqValidity" | "Lt" | "LtEq" | "Gt" | "GtEq" => {
                    Some("Boolean".into())
                }
                "And" | "Or" | "Xor"
                    if left_ty.as_deref() == Some("Boolean")
                        || right_ty.as_deref() == Some("Boolean") =>
                {
                    Some("Boolean".into())
                }
                _ => None,
            };
            let id = self.push(ExprNode::BinaryExpr {
                left: left_id,
                op: format!("Operator.{op}"),
                right: right_id,
            });
            return Some((id, dtype));
        }

        // 3. Outer parentheses wrapping the entire expression
        if display.starts_with('(') && wraps_entire_expr(display) {
            let inner = display.strip_prefix('(')?.strip_suffix(')')?;
            return self.parse(inner, ctx, depth + 1);
        }

        // 4. `when(p).then(t).otherwise(f)` when `.otherwise(...)` is the outermost call
        if let Some(ternary) = self.try_parse_when(display, &ctx, depth) {
            return Some(ternary);
        }

        // 5. Postfix method call: `<receiver>[.<ns>].<method>(<args>)`
        let open = outermost_call_open(display)?;
        let arguments = display[open + 1..].strip_suffix(')')?;
        let prefix = &display[..open];
        let dot_pos = last_top_level_dot(prefix)?;
        let (recv_and_ns, method) = (&prefix[..dot_pos], &prefix[dot_pos + 1..]);
        let (receiver, namespace) = split_namespace(recv_and_ns);

        // Special handling for `struct.field_by_name(name)()`
        if namespace == "struct" && arguments.is_empty() {
            if let Some(field_name) = method
                .strip_prefix("field_by_name(")
                .and_then(|s| s.strip_suffix(')'))
            {
                if field_name.contains(['(', ')', '"', '\n', '\r']) {
                    return None;
                }
                let (expr, recv_dtype) = self.parse(receiver, ctx, depth + 1)?;
                let field_dtype = recv_dtype
                    .as_deref()
                    .and_then(parse_display_struct_fields)
                    .and_then(|fields| {
                        fields
                            .into_iter()
                            .find(|(k, _)| k == field_name)
                            .map(|(_, v)| v.to_owned())
                    });
                let id = self.push(ExprNode::StructField {
                    expr,
                    name: field_name.to_owned(),
                });
                return Some((id, field_dtype));
            }
        }

        // Never promote Python UDFs to exact.
        if namespace.is_empty() && method == "python_udf" {
            return None;
        }

        let requires_list = ctx.requires_list;
        let recv_ctx = ctx.with_requires_list(namespace == "list" && method != "concat");
        let (expr, recv_dtype) = self.parse(receiver, recv_ctx, depth + 1)?;
        let ctx = ctx.with_requires_list(false);

        match (namespace, method) {
            // --- List / Array eval & agg ---
            ("list" | "arr" | "array", "eval" | "agg") => {
                self.parse_list_eval_or_agg(namespace, method, expr, recv_dtype, arguments, depth)
            }

            // --- Struct namespace ---
            ("struct", "with_fields" | "eval") => {
                let with_fields = method == "with_fields";
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.is_empty() {
                    return None;
                }
                let inner_ctx = ctx.struct_body(recv_dtype.as_deref());
                let mut evaluation = Vec::with_capacity(parts.len());
                let mut seen_names = BTreeSet::new();
                for part in parts {
                    let (item_id, _) = self.parse(part, inner_ctx.clone(), depth + 1)?;
                    let (output_name, clean_expr) = self.extract_named_expr(item_id)?;
                    if !seen_names.insert(output_name.clone()) {
                        return None;
                    }
                    evaluation.push(NamedExpr {
                        output_name,
                        expr: clean_expr,
                    });
                }
                let id = self.push(ExprNode::StructEval {
                    expr,
                    evaluation,
                    with_fields,
                });
                Some((id, Some("Struct".into())))
            }

            // --- Struct construction (`as_struct`) ---
            ("", "as_struct") => {
                let mut item_ids = vec![expr];
                if !arguments.is_empty() {
                    let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                    if !rest.is_empty() {
                        return None;
                    }
                    for part in parts {
                        let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                        item_ids.push(arg_id);
                    }
                }
                let mut fields = Vec::with_capacity(item_ids.len());
                let mut seen_names = BTreeSet::new();
                for item_id in item_ids {
                    let (output_name, clean_expr) = self.extract_named_expr(item_id)?;
                    if !seen_names.insert(output_name.clone()) {
                        return None;
                    }
                    fields.push(NamedExpr {
                        output_name,
                        expr: clean_expr,
                    });
                }
                let id = self.push(ExprNode::Struct { fields });
                Some((id, Some("Struct".into())))
            }

            // --- Alias ---
            ("", "alias") => {
                let (name, end) = quoted(arguments)?;
                if end != arguments.len() {
                    return None;
                }
                let id = self.push(ExprNode::Alias { expr, name });
                Some((id, recv_dtype))
            }

            // --- Cast / Strict cast ---
            ("", "cast" | "strict_cast") => {
                let target = arguments.trim();
                if target.is_empty() {
                    return None;
                }
                let id = self.push(ExprNode::Cast {
                    expr,
                    source_dtype: (method == "strict_cast").then_some(recv_dtype).flatten(),
                    dtype: target.into(),
                    options: (method == "strict_cast").then_some(0),
                });
                Some((id, Some(target.into())))
            }

            // --- Core elementwise methods ---
            ("", "fill_null" | "coalesce" | "replace" | "replace_strict") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.is_empty() {
                    return None;
                }
                let mut args = vec![expr];
                let mut out_dtype = if matches!(method, "fill_null" | "coalesce") {
                    recv_dtype
                } else {
                    // `replace` and `replace_strict` may change element dtype
                    // (including to List/Array/Struct via `return_dtype`).
                    None
                };
                for part in parts {
                    let (arg_id, arg_ty) = self.parse(part, ctx.clone(), depth + 1)?;
                    if matches!(method, "fill_null" | "coalesce") {
                        out_dtype = merge_recovered_dtypes(out_dtype, arg_ty);
                    }
                    args.push(arg_id);
                }
                let id = self.push(ExprNode::Function {
                    name: method.into(),
                    args,
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, out_dtype))
            }
            ("", "is_null" | "is_not_null" | "is_nan" | "is_not_nan" | "not")
                if arguments.is_empty() =>
            {
                let name = match method {
                    "is_null" => "BooleanFunction.IsNull",
                    "is_not_null" => "BooleanFunction.IsNotNull",
                    "is_nan" => "BooleanFunction.IsNan",
                    "is_not_nan" => "BooleanFunction.IsNotNan",
                    "not" => "BooleanFunction.Not",
                    _ => unreachable!(),
                };
                let id = self.push(ExprNode::Function {
                    name: name.into(),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("Boolean".into())))
            }
            ("", "is_in") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [other] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (other_id, _) = self.parse(other, ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: "BooleanFunction.IsIn".into(),
                    args: vec![expr, other_id],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("Boolean".into())))
            }
            ("", "abs" | "negate" | "round" | "sign" | "ceil" | "floor")
                if arguments.is_empty() =>
            {
                let id = self.push(ExprNode::Function {
                    name: method.into(),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, recv_dtype))
            }
            ("", "clip") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.is_empty() || parts.len() > 2 {
                    return None;
                }
                let mut args = vec![expr];
                for part in parts {
                    let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                    args.push(arg_id);
                }
                let id = self.push(ExprNode::Function {
                    name: "clip".into(),
                    args,
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, recv_dtype))
            }
            ("", "map_field_names") if arguments.is_empty() => {
                let id = self.push(ExprNode::Function {
                    name: "StructFunction.MapFieldNames".into(),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("Struct".into())))
            }
            ("", "repeat_by") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [count] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (count_id, _) = self.parse(count, ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: "repeat_by".into(),
                    args: vec![expr, count_id],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                let out_dtype = recv_dtype.map(|t| format!("List({t})"));
                Some((id, out_dtype))
            }

            // --- Height-preserving / height-changing series ops ---
            ("", "diff") => {
                // describe_plan omits null_behavior ("drop" vs "ignore"), so model
                // conservatively as Changing (preserves soundness for both modes).
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.len() != 1 {
                    return None;
                }
                let (n_id, _) = self.parse(parts[0], ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: "diff".into(),
                    args: vec![expr, n_id],
                    height: FunctionHeight::Changing,
                    options: None,
                });
                Some((id, None))
            }
            ("", "reverse" | "unique" | "unique_stable" | "drop_nulls" | "drop_nans")
                if arguments.is_empty() =>
            {
                let height = if method == "reverse" {
                    FunctionHeight::Preserving
                } else {
                    FunctionHeight::Changing
                };
                let id = self.push(ExprNode::Function {
                    name: method.into(),
                    args: vec![expr],
                    height,
                    options: None,
                });
                Some((id, recv_dtype))
            }
            ("", "cum_sum" | "cum_count" | "cum_min" | "cum_max" | "cum_prod")
                if arguments.is_empty() =>
            {
                let id = self.push(ExprNode::Function {
                    name: method.into(),
                    args: vec![expr],
                    height: FunctionHeight::Preserving,
                    options: None,
                });
                let out_dtype = if matches!(method, "cum_min" | "cum_max") {
                    recv_dtype
                } else {
                    None
                };
                Some((id, out_dtype))
            }
            ("", "sort") if matches!(arguments, "asc" | "desc") => {
                let id = self.push(ExprNode::Sort {
                    expr,
                    descending: arguments == "desc",
                    nulls_last: None,
                });
                Some((id, recv_dtype))
            }
            ("", "filter") => {
                let (by, _) = self.parse(arguments, ctx, depth + 1)?;
                let id = self.push(ExprNode::Filter { input: expr, by });
                Some((id, recv_dtype))
            }
            ("", "get" | "gather") => {
                let (idx, _) = self.parse(arguments, ctx, depth + 1)?;
                let id = self.push(ExprNode::Gather {
                    expr,
                    idx,
                    scalar: method == "get",
                });
                Some((id, recv_dtype))
            }
            ("", "slice") => {
                let (parts, rest) = split_expressions(arguments);
                if !rest.is_empty() {
                    return None;
                }
                let [offset, length] = parts.as_slice() else {
                    return None;
                };
                let (off_id, _) =
                    self.parse(offset.strip_prefix("offset=")?, ctx.clone(), depth + 1)?;
                let (len_id, _) = self.parse(length.strip_prefix("length=")?, ctx, depth + 1)?;
                let id = self.push(ExprNode::Slice {
                    input: expr,
                    offset: off_id,
                    length: len_id,
                });
                Some((id, recv_dtype))
            }
            ("", "shift" | "shift_and_fill") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let expected = if method == "shift" { 1 } else { 2 };
                if !rest.is_empty() || parts.len() != expected {
                    return None;
                }
                let mut args = vec![expr];
                for part in parts {
                    let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                    args.push(arg_id);
                }
                let id = self.push(ExprNode::Function {
                    name: method.into(),
                    args,
                    height: FunctionHeight::Preserving,
                    options: None,
                });
                Some((id, recv_dtype))
            }
            ("", "over") => {
                // Display omits mapping_strategy. Only promote to exact when a
                // list operation immediately consumes a windowed scalar column
                // (proving mapping_strategy="join").
                if ctx.allow_element || !requires_list {
                    return None;
                }
                let col_dtype = match &self.nodes[expr] {
                    ExprNode::Column(_) => recv_dtype.as_deref()?,
                    _ => return None,
                };
                if col_dtype.starts_with("List(") || matches!(col_dtype, "Unknown" | "Object") {
                    return None;
                }
                let (partitions, tail) = split_expressions(
                    arguments
                        .strip_prefix("partition_by: ")
                        .unwrap_or(arguments)
                        .strip_prefix('[')?,
                );
                let mut partition_by = Vec::with_capacity(partitions.len());
                for part in partitions {
                    let (pid, _) = self.parse(part, ctx.clone(), depth + 1)?;
                    partition_by.push(pid);
                }
                let order_by = if tail.is_empty() {
                    Vec::new()
                } else {
                    let (oid, _) =
                        self.parse(tail.strip_prefix(", order_by: ")?, ctx.clone(), depth + 1)?;
                    vec![oid]
                };
                let out_dtype = format!("List({col_dtype})");
                let id = self.push(ExprNode::Window {
                    function: expr,
                    partition_by,
                    order_by,
                    order_options: None,
                    join_mapping: true,
                    explode_mapping: false,
                    rolling: false,
                });
                Some((id, Some(out_dtype)))
            }
            ("", "int_range" | "repeat") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [end] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (end_id, _) = self.parse(end, ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: if method == "int_range" {
                        "RangeFunction.IntRange".into()
                    } else {
                        method.into()
                    },
                    args: vec![expr, end_id],
                    height: FunctionHeight::Generating,
                    options: None,
                });
                Some((id, None))
            }

            // --- Aggregations ---
            (
                "",
                "implode" | "first" | "last" | "first_non_null" | "last_non_null" | "sum" | "mean"
                | "median" | "product" | "count" | "len" | "null_count" | "n_unique"
                | "approx_n_unique" | "arg_min" | "arg_max" | "nan_min" | "nan_max",
            ) if arguments.is_empty() => {
                let out_dtype = match method {
                    "first" | "last" | "first_non_null" | "last_non_null" => recv_dtype,
                    "implode" => recv_dtype.map(|t| format!("List({t})")),
                    _ => None,
                };
                let id = self.push(ExprNode::Agg {
                    name: method.into(),
                    args: vec![expr],
                });
                Some((id, out_dtype))
            }
            ("", "item") if matches!(arguments, "" | "allow_empty=true" | "allow_empty=false") => {
                let id = self.push(ExprNode::Agg {
                    name: "item".into(),
                    args: vec![expr],
                });
                Some((id, recv_dtype))
            }
            ("", "min" | "max")
                if matches!(
                    arguments,
                    "" | "propagate_nulls"
                        | "ignore_nulls"
                        | "propagate_nulls=true"
                        | "propagate_nulls=false"
                        | "ignore_nulls=true"
                        | "ignore_nulls=false"
                ) =>
            {
                let id = self.push(ExprNode::Agg {
                    name: method.into(),
                    args: vec![expr],
                });
                Some((id, recv_dtype))
            }
            ("", "std" | "var" | "skew" | "kurtosis" | "entropy") => {
                let id = self.push(ExprNode::Agg {
                    name: method.into(),
                    args: vec![expr],
                });
                Some((id, Some("Float64".into())))
            }
            ("", "has_nulls") if arguments.is_empty() => {
                let id = self.push(ExprNode::Agg {
                    name: "BooleanFunction.HasNulls".into(),
                    args: vec![expr],
                });
                Some((id, Some("Boolean".into())))
            }
            ("", "quantile") => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [q] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (q_id, _) = self.parse(q, ctx, depth + 1)?;
                let id = self.push(ExprNode::Agg {
                    name: "quantile".into(),
                    args: vec![expr, q_id],
                });
                Some((id, Some("Float64".into())))
            }
            ("", "any_ignore_nulls" | "all_ignore_nulls" | "any" | "all") => {
                let name = match (method, arguments) {
                    ("any_ignore_nulls", "") | ("any", "ignore_nulls" | "ignore_nulls=true") => {
                        "BooleanFunction.Any"
                    }
                    ("all_ignore_nulls", "") | ("all", "ignore_nulls" | "ignore_nulls=true") => {
                        "BooleanFunction.All"
                    }
                    ("any", "" | "ignore_nulls=false") => "BooleanFunction.Any(ignore_nulls=false)",
                    ("all", "" | "ignore_nulls=false") => "BooleanFunction.All(ignore_nulls=false)",
                    _ => return None,
                };
                let id = self.push(ExprNode::Agg {
                    name: name.into(),
                    args: vec![expr],
                });
                Some((id, Some("Boolean".into())))
            }

            // --- String namespace ---
            ("str", _) => self.parse_str_method(method, expr, arguments, ctx, depth),

            // --- Temporal namespace ---
            ("dt", _) => self.parse_dt_method(method, expr, arguments, ctx, depth),

            // --- List / Array namespace (non-eval/agg) ---
            ("list" | "arr" | "array", _) => self.parse_list_or_array_method(
                namespace, method, expr, recv_dtype, arguments, ctx, depth,
            ),

            _ => None,
        }
    }

    fn parse_list_eval_or_agg(
        &mut self,
        namespace: &str,
        method: &str,
        input: ExprId,
        recv_dtype: Option<String>,
        arguments: &str,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        let is_agg = method == "agg";
        let is_array = namespace != "list";
        let (body, as_list) = if is_array && !is_agg {
            if let Some(stripped) = arguments.strip_suffix(", as_list=true") {
                (stripped.trim(), true)
            } else if let Some(stripped) = arguments.strip_suffix(", as_list=false") {
                (stripped.trim(), false)
            } else {
                (arguments.trim(), false)
            }
        } else {
            (arguments.trim(), false)
        };
        let element_dtype = recv_dtype.as_deref().and_then(strip_container_dtype);

        // Preserve exact lowering for list.unique() / list.unique(maintain_order=True)
        if !is_agg && matches!(body, "element().unique()" | "element().unique_stable()") {
            let prefix = if is_array && !as_list {
                "ArrayFunction"
            } else {
                "ListFunction"
            };
            let op = if body.contains("stable") {
                "Unique(stable)"
            } else {
                "Unique"
            };
            let id = self.push(ExprNode::Function {
                name: format!("{prefix}.{op}"),
                args: vec![input],
                options: None,
                height: FunctionHeight::Elementwise,
            });
            let out_dtype = if is_array && as_list {
                element_dtype.map(|ty| format!("List({ty})"))
            } else {
                recv_dtype
            };
            return Some((id, out_dtype));
        }

        // Preserve verbatim multiline string literal recovery for
        // `element().strict_cast(String) + "..."`
        let (function, body_dtype) =
            if !is_agg && body.starts_with("element().strict_cast(String) + ") {
                let text = body.strip_prefix("element().strict_cast(String) + ")?;
                let literal = serde_json::from_str::<String>(&text.replace('\n', "\\n"))
                    .ok()
                    .or_else(|| {
                        let raw = text.strip_prefix('"')?.strip_suffix('"')?;
                        raw.char_indices()
                            .all(|(i, c)| {
                                c != '"' || raw[i + 1..].trim_start_matches('"').starts_with('\n')
                            })
                            .then(|| raw.to_owned())
                    })?;
                let elem = self.push(ExprNode::Element);
                let cast = self.push(ExprNode::Cast {
                    expr: elem,
                    source_dtype: element_dtype,
                    dtype: "String".into(),
                    options: Some(0),
                });
                let lit = self.push(ExprNode::Literal {
                    value: literal,
                    dtype: "String".into(),
                    is_series: false,
                    non_null: Some(true),
                    known_len: None,
                    all_null: false,
                });
                let bin = self.push(ExprNode::BinaryExpr {
                    left: cast,
                    right: lit,
                    op: "Plus".into(),
                });
                (bin, Some("String".into()))
            } else {
                self.parse(body, ParseScope::list_body(element_dtype), depth + 1)?
            };

        let out_dtype = if is_agg {
            matches!(self.nodes[function], ExprNode::Agg { .. } | ExprNode::Len)
                .then_some(body_dtype)
                .flatten()
        } else if is_array && !as_list {
            let width = recv_dtype.as_deref().and_then(parse_array_width);
            match (body_dtype, width) {
                (Some(inner), Some(w)) => Some(format!("Array({inner}, {w})")),
                _ => Some("Array(Unknown, 0)".into()),
            }
        } else {
            Some(format!(
                "List({})",
                body_dtype.as_deref().unwrap_or("Unknown")
            ))
        };

        let node = if is_agg {
            ExprNode::ListAgg { input, function }
        } else {
            ExprNode::ListEval { input, function }
        };
        Some((self.push(node), out_dtype))
    }

    fn parse_str_method(
        &mut self,
        method: &str,
        expr: ExprId,
        arguments: &str,
        ctx: ParseScope,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        let (name, height, out_dtype) = match method {
            "strip_chars" => (
                "StringFunction.StripChars",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "strip_chars_start" => (
                "StringFunction.StripCharsStart",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "strip_chars_end" => (
                "StringFunction.StripCharsEnd",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "strip_prefix" => (
                "StringFunction.StripPrefix",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "strip_suffix" => (
                "StringFunction.StripSuffix",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "replace" | "replace_all" => (
                "StringFunction.Replace",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "replace_many" => (
                "StringFunction.ReplaceMany",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "split" => (
                "StringFunction.Split",
                FunctionHeight::Elementwise,
                Some("List(String)"),
            ),
            "split_exact" => (
                "StringFunction.SplitExact",
                FunctionHeight::Elementwise,
                Some("Struct"),
            ),
            "splitn" => (
                "StringFunction.SplitN",
                FunctionHeight::Elementwise,
                Some("Struct"),
            ),
            "starts_with" => (
                "StringFunction.StartsWith",
                FunctionHeight::Elementwise,
                Some("Boolean"),
            ),
            "ends_with" => (
                "StringFunction.EndsWith",
                FunctionHeight::Elementwise,
                Some("Boolean"),
            ),
            "contains" => (
                "StringFunction.Contains",
                FunctionHeight::Elementwise,
                Some("Boolean"),
            ),
            "contains_any" => (
                "StringFunction.ContainsAny",
                FunctionHeight::Elementwise,
                Some("Boolean"),
            ),
            "to_uppercase" => (
                "StringFunction.Uppercase",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "to_lowercase" => (
                "StringFunction.Lowercase",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "to_titlecase" => (
                "StringFunction.Titlecase",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "slice" => (
                "StringFunction.Slice",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "head" => (
                "StringFunction.Head",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "tail" => (
                "StringFunction.Tail",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "extract" => (
                "StringFunction.Extract",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "extract_all" => (
                "StringFunction.ExtractAll",
                FunctionHeight::Elementwise,
                Some("List(String)"),
            ),
            "len_chars" => (
                "StringFunction.LenChars",
                FunctionHeight::Elementwise,
                Some("UInt32"),
            ),
            "len_bytes" => (
                "StringFunction.LenBytes",
                FunctionHeight::Elementwise,
                Some("UInt32"),
            ),
            "to_integer" => (
                "StringFunction.ToInteger",
                FunctionHeight::Elementwise,
                None,
            ),
            "to_decimal" => (
                "StringFunction.ToDecimal",
                FunctionHeight::Elementwise,
                None,
            ),
            "pad_start" => (
                "StringFunction.PadStart",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "pad_end" => (
                "StringFunction.PadEnd",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "zfill" => (
                "StringFunction.ZFill",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "reverse" => (
                "StringFunction.Reverse",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "count_matches" => (
                "StringFunction.CountMatches",
                FunctionHeight::Elementwise,
                Some("UInt32"),
            ),
            "find" => (
                "StringFunction.Find",
                FunctionHeight::Elementwise,
                Some("UInt32"),
            ),
            "escape_regex" => (
                "StringFunction.EscapeRegex",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "normalize" => (
                "StringFunction.Normalize",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "json_path_match" => (
                "StringFunction.JsonPathMatch",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "hex_encode" => (
                "StringFunction.HexEncode",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "hex_decode" => (
                "StringFunction.HexDecode",
                FunctionHeight::Elementwise,
                Some("Binary"),
            ),
            "base64_encode" => (
                "StringFunction.Base64Encode",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            "base64_decode" => (
                "StringFunction.Base64Decode",
                FunctionHeight::Elementwise,
                Some("Binary"),
            ),
            "concat_horizontal" => (
                "StringFunction.ConcatHorizontal",
                FunctionHeight::Elementwise,
                Some("String"),
            ),
            // describe_plan omits whether format is None (inferred across series) or explicit.
            "strptime" => ("StringFunction.Strptime", FunctionHeight::Preserving, None),
            "concat_vertical" => {
                let mut args = vec![expr];
                if !arguments.is_empty() {
                    let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                    if !rest.is_empty() {
                        return None;
                    }
                    for part in parts {
                        let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                        args.push(arg_id);
                    }
                }
                let id = self.push(ExprNode::Agg {
                    name: "StringFunction.ConcatVertical".into(),
                    args,
                });
                return Some((id, Some("String".into())));
            }
            _ => return None,
        };
        let mut args = vec![expr];
        if !arguments.is_empty() {
            let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
            if !rest.is_empty() {
                return None;
            }
            for part in parts {
                let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                args.push(arg_id);
            }
        }
        let id = self.push(ExprNode::Function {
            name: name.into(),
            args,
            height,
            options: None,
        });
        Some((id, out_dtype.map(str::to_owned)))
    }

    fn parse_dt_method(
        &mut self,
        method: &str,
        expr: ExprId,
        arguments: &str,
        ctx: ParseScope,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        let (name, out_dtype) = match method {
            "year" => ("TemporalFunction.Year", Some("Int32")),
            "month" => ("TemporalFunction.Month", Some("Int8")),
            "day" => ("TemporalFunction.Day", Some("Int8")),
            "hour" => ("TemporalFunction.Hour", Some("Int8")),
            "minute" => ("TemporalFunction.Minute", Some("Int8")),
            "second" => ("TemporalFunction.Second", Some("Int8")),
            "millisecond" => ("TemporalFunction.Millisecond", Some("Int32")),
            "microsecond" => ("TemporalFunction.Microsecond", Some("Int32")),
            "nanosecond" => ("TemporalFunction.Nanosecond", Some("Int32")),
            "ordinal_day" => ("TemporalFunction.OrdinalDay", Some("Int16")),
            "weekday" => ("TemporalFunction.WeekDay", Some("Int8")),
            "week" => ("TemporalFunction.Week", Some("Int8")),
            "iso_year" => ("TemporalFunction.IsoYear", Some("Int32")),
            "quarter" => ("TemporalFunction.Quarter", Some("Int8")),
            "date" => ("TemporalFunction.Date", Some("Date")),
            "time" => ("TemporalFunction.Time", Some("Time")),
            "to_string" | "strftime" => ("TemporalFunction.ToString", Some("String")),
            "truncate" => ("TemporalFunction.Truncate", None),
            "round" => ("TemporalFunction.Round", None),
            "offset_by" => ("TemporalFunction.OffsetBy", None),
            "epoch" => ("TemporalFunction.Epoch", Some("Int64")),
            "timestamp" => ("TemporalFunction.Timestamp", Some("Int64")),
            "total_days" => ("TemporalFunction.TotalDays", Some("Int64")),
            "total_hours" => ("TemporalFunction.TotalHours", Some("Int64")),
            "total_minutes" => ("TemporalFunction.TotalMinutes", Some("Int64")),
            "total_seconds" => ("TemporalFunction.TotalSeconds", Some("Int64")),
            "total_milliseconds" => ("TemporalFunction.TotalMilliseconds", Some("Int64")),
            "total_microseconds" => ("TemporalFunction.TotalMicroseconds", Some("Int64")),
            "total_nanoseconds" => ("TemporalFunction.TotalNanoseconds", Some("Int64")),
            "replace_time_zone" => ("TemporalFunction.ReplaceTimeZone", None),
            "convert_time_zone" => ("TemporalFunction.ConvertTimeZone", None),
            "cast_time_unit" => ("TemporalFunction.CastTimeUnit", None),
            "is_leap_year" => ("TemporalFunction.IsLeapYear", Some("Boolean")),
            "month_start" => ("TemporalFunction.MonthStart", None),
            "month_end" => ("TemporalFunction.MonthEnd", None),
            "days_in_month" => ("TemporalFunction.DaysInMonth", Some("Int8")),
            _ => return None,
        };
        let mut args = vec![expr];
        if !arguments.is_empty() {
            let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
            if !rest.is_empty() {
                return None;
            }
            for part in parts {
                let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                args.push(arg_id);
            }
        }
        let id = self.push(ExprNode::Function {
            name: name.into(),
            args,
            height: FunctionHeight::Elementwise,
            options: None,
        });
        Some((id, out_dtype.map(str::to_owned)))
    }

    #[allow(clippy::too_many_arguments)]
    fn parse_list_or_array_method(
        &mut self,
        namespace: &str,
        method: &str,
        expr: ExprId,
        recv_dtype: Option<String>,
        arguments: &str,
        ctx: ParseScope,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        let is_array = namespace != "list";
        let prefix = if is_array {
            "ArrayFunction"
        } else {
            "ListFunction"
        };
        match method {
            "concat" => {
                // Every operand must have a known dtype so container vs scalar
                // flattening (length_args / array_args) is unambiguous.
                let mut operands = vec![(expr, recv_dtype?)];
                if !arguments.is_empty() {
                    let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                    if !rest.is_empty() {
                        return None;
                    }
                    for part in parts {
                        let (arg_id, arg_ty) = self.parse(part, ctx.clone(), depth + 1)?;
                        operands.push((arg_id, arg_ty?));
                    }
                }
                let mut args = Vec::with_capacity(operands.len());
                let mut container_args = Vec::new();
                let mut inner: Option<String> = None;
                for (id, ty) in operands {
                    let matches_container = (!is_array && ty.starts_with("List("))
                        || (is_array && ty.starts_with("Array("));
                    let elem_ty = if matches_container {
                        container_args.push(id);
                        strip_container_dtype(&ty)?
                    } else {
                        ty
                    };
                    if let Some(prev) = &inner {
                        if prev == "Null" {
                            inner = Some(elem_ty);
                        } else if elem_ty != "Null" && prev != &elem_ty {
                            inner = Some("Unknown".into());
                        }
                    } else {
                        inner = Some(elem_ty);
                    }
                    args.push(id);
                }
                let elem_ty = inner.unwrap_or_else(|| "Unknown".into());
                let out_dtype = if is_array {
                    if container_args.is_empty() {
                        format!("Array({elem_ty}, {})", args.len())
                    } else {
                        format!("Array({elem_ty}, 0)")
                    }
                } else {
                    format!("List({elem_ty})")
                };
                let id = self.push(if is_array {
                    ExprNode::ConcatArray {
                        args,
                        array_args: container_args,
                    }
                } else {
                    ExprNode::ConcatList {
                        args,
                        length_args: container_args,
                    }
                });
                Some((id, Some(out_dtype)))
            }
            "get" => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [index] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                if is_array {
                    // describe_plan omits null_on_oob; only accept proven in-bounds
                    // fixed-array indices so OOB null_on_oob=True stays inferred.
                    let n = index
                        .strip_prefix("dyn int: ")
                        .unwrap_or(index)
                        .parse::<i64>()
                        .ok()?;
                    let width = recv_dtype.as_deref().and_then(parse_array_width)? as i64;
                    if !(-width..width).contains(&n) {
                        return None;
                    }
                }
                let (idx_id, _) = self.parse(index, ctx, depth + 1)?;
                let elem_ty = recv_dtype.as_deref().and_then(strip_container_dtype);
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.Get"),
                    args: vec![expr, idx_id],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, elem_ty))
            }
            "length" if arguments.is_empty() => {
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.Length"),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("UInt32".into())))
            }
            "sort" | "drop_nulls" | "reverse" if arguments.is_empty() => {
                let op = match method {
                    "sort" => "Sort",
                    "drop_nulls" => "DropNulls",
                    "reverse" => "Reverse",
                    _ => unreachable!(),
                };
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.{op}"),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                let out_dtype = if is_array && method == "drop_nulls" {
                    recv_dtype
                        .as_deref()
                        .and_then(strip_container_dtype)
                        .map(|ty| format!("List({ty})"))
                } else {
                    recv_dtype
                };
                Some((id, out_dtype))
            }
            "shift" | "slice" | "gather_every" | "gather" => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.is_empty() {
                    return None;
                }
                let mut args = vec![expr];
                for part in parts {
                    let (arg_id, _) = self.parse(part, ctx.clone(), depth + 1)?;
                    args.push(arg_id);
                }
                let op = match method {
                    "shift" => "Shift",
                    "slice" => "Slice",
                    "gather_every" => "GatherEvery",
                    "gather" => "Gather",
                    _ => unreachable!(),
                };
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.{op}"),
                    args,
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                let out_dtype = if is_array && method != "shift" {
                    None
                } else {
                    recv_dtype
                };
                Some((id, out_dtype))
            }
            "join" => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [sep] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (sep_id, _) = self.parse(sep, ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.Join"),
                    args: vec![expr, sep_id],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("String".into())))
            }
            "contains" => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [item] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                let (item_id, _) = self.parse(item, ctx, depth + 1)?;
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.Contains"),
                    args: vec![expr, item_id],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, Some("Boolean".into())))
            }
            "sum" | "min" | "max" | "mean" | "median" | "n_unique" | "null_count" | "first"
            | "last"
                if arguments.is_empty() =>
            {
                let op = match method {
                    "sum" => "Sum",
                    "min" => "Min",
                    "max" => "Max",
                    "mean" => "Mean",
                    "median" => "Median",
                    "n_unique" => "NUnique",
                    "null_count" => "NullCount",
                    "first" => "First",
                    "last" => "Last",
                    _ => unreachable!(),
                };
                let elem_ty = recv_dtype.as_deref().and_then(strip_container_dtype);
                let out_dtype = match method {
                    "sum" | "n_unique" | "null_count" => None,
                    "mean" | "median" => Some("Float64".into()),
                    _ => elem_ty,
                };
                let id = self.push(ExprNode::Function {
                    name: format!("{prefix}.{op}"),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                Some((id, out_dtype))
            }
            _ => None,
        }
    }

    fn try_parse_when(
        &mut self,
        display: &str,
        ctx: &ParseScope,
        depth: usize,
    ) -> Option<(ExprId, Option<String>)> {
        let mask = display.strip_prefix("when(")?;
        let last_dot = last_top_level_dot(display)?;
        if !display[last_dot..].starts_with(".otherwise(") || !display.ends_with(')') {
            return None;
        }
        let find_close = |start: usize| {
            let mut nesting = 0usize;
            punctuation(&mask[start..]).find_map(|(i, ch)| match ch {
                '(' | '[' | '{' => {
                    nesting += 1;
                    None
                }
                ')' if nesting == 0 => Some(start + i),
                ')' | ']' | '}' => {
                    nesting = nesting.checked_sub(1)?;
                    None
                }
                _ => None,
            })
        };
        let pred_end = find_close(0)?;
        let then_kw = ").then(";
        let otherwise_kw = ").otherwise(";
        if !mask[pred_end..].starts_with(then_kw) {
            return None;
        }
        let arm_start = pred_end + then_kw.len();
        let arm_end = find_close(arm_start)?;
        let fallback = mask[arm_end..]
            .strip_prefix(otherwise_kw)?
            .strip_suffix(')')?;
        let (predicate, _) = self.parse(&mask[..pred_end], ctx.clone(), depth + 1)?;
        let (truthy, truthy_ty) = self.parse(&mask[arm_start..arm_end], ctx.clone(), depth + 1)?;
        let (falsy, falsy_ty) = self.parse(fallback, ctx.clone(), depth + 1)?;
        let out_dtype = merge_recovered_dtypes(truthy_ty, falsy_ty);
        let id = self.push(ExprNode::Ternary {
            predicate,
            truthy,
            falsy,
        });
        Some((id, out_dtype))
    }

    fn extract_named_expr(&self, id: ExprId) -> Option<(String, ExprId)> {
        if let ExprNode::Alias { expr, name } = &self.nodes[id] {
            return Some((name.clone(), *expr));
        }
        let name = self.infer_output_name(id, 0)?;
        Some((name, id))
    }

    fn infer_output_name(&self, id: ExprId, depth: usize) -> Option<String> {
        if depth >= 64 {
            return None;
        }
        match &self.nodes[id] {
            ExprNode::Column(name) | ExprNode::Field(name) => Some(name.clone()),
            ExprNode::StructField { name, .. } | ExprNode::Alias { name, .. } => Some(name.clone()),
            ExprNode::Literal {
                is_series: false, ..
            } => Some("literal".into()),
            ExprNode::Len => Some("len".into()),
            ExprNode::Cast { expr, .. }
            | ExprNode::Sort { expr, .. }
            | ExprNode::SortBy { expr, .. }
            | ExprNode::TopKBy { expr, .. }
            | ExprNode::Filter { input: expr, .. }
            | ExprNode::Gather { expr, .. }
            | ExprNode::Slice { input: expr, .. }
            | ExprNode::Explode { expr, .. }
            | ExprNode::MinMaxBy { expr, .. }
            | ExprNode::ListEval { input: expr, .. }
            | ExprNode::ListAgg { input: expr, .. }
            | ExprNode::StructEval { expr, .. }
            | ExprNode::BinaryExpr { left: expr, .. }
            | ExprNode::Ternary { truthy: expr, .. } => self.infer_output_name(*expr, depth + 1),
            ExprNode::Agg { args, .. }
            | ExprNode::Function { args, .. }
            | ExprNode::ConcatList { args, .. }
            | ExprNode::ConcatArray { args, .. } => args
                .first()
                .and_then(|&arg| self.infer_output_name(arg, depth + 1)),
            _ => None,
        }
    }
}

fn displayed_field(display: &str) -> Option<String> {
    let (name, end) = quoted(display.strip_prefix("field(")?)?;
    (display.get(6 + end..) == Some(")")).then_some(name)
}

fn parse_array_width(dtype: &str) -> Option<usize> {
    let inner = dtype.strip_prefix("Array(")?.strip_suffix(')')?;
    if let Some((_, shape)) = inner.rsplit_once(", shape=(") {
        shape.split(',').next()?.parse().ok()
    } else {
        inner.rsplit_once(", ")?.1.parse().ok()
    }
}

fn merge_recovered_dtypes(left: Option<String>, right: Option<String>) -> Option<String> {
    match (left, right) {
        (Some(l), Some(r)) if l == r => Some(l),
        (Some(l), Some(r)) if r == "Null" || r == "List(Null)" => Some(l),
        (Some(l), Some(r)) if l == "Null" || l == "List(Null)" => Some(r),
        _ => None,
    }
}

fn wraps_entire_expr(display: &str) -> bool {
    let mut nesting = 0usize;
    for (pos, ch) in punctuation(display) {
        match ch {
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => {
                let Some(next) = nesting.checked_sub(1) else {
                    return false;
                };
                nesting = next;
                if nesting == 0 {
                    return pos + 1 == display.len() && ch == ')';
                }
            }
            _ => {}
        }
    }
    false
}

fn outermost_call_open(display: &str) -> Option<usize> {
    if !display.ends_with(')') {
        return None;
    }
    let mut nesting = 0usize;
    let mut open = None;
    for (pos, ch) in punctuation(display) {
        match ch {
            '(' | '[' | '{' => {
                if nesting == 0 && ch == '(' {
                    open = Some(pos);
                }
                nesting += 1;
            }
            ')' | ']' | '}' => {
                nesting = nesting.checked_sub(1)?;
            }
            _ => {}
        }
    }
    (nesting == 0).then_some(open).flatten()
}

fn last_top_level_dot(expr: &str) -> Option<usize> {
    let mut nesting = 0usize;
    let mut dot = None;
    for (pos, ch) in punctuation(expr) {
        match ch {
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => nesting = nesting.checked_sub(1)?,
            '.' if nesting == 0 => dot = Some(pos),
            _ => {}
        }
    }
    (nesting == 0).then_some(dot).flatten()
}

fn split_namespace(expr: &str) -> (&str, &str) {
    if let Some(pos) = last_top_level_dot(expr) {
        let suffix = &expr[pos + 1..];
        if matches!(
            suffix,
            "bin" | "cat" | "str" | "dt" | "list" | "arr" | "array" | "struct"
        ) {
            return (&expr[..pos], suffix);
        }
    }
    (expr, "")
}

fn parse_list_literal(display: &str) -> Option<(usize, String)> {
    if !display.starts_with('[') || !display.ends_with(']') {
        return None;
    }
    if let Ok(items) = serde_json::from_str::<Vec<Value>>(display) {
        let dtype = if items.is_empty() {
            "List(Null)".into()
        } else {
            "List(Unknown)".into()
        };
        return Some((items.len(), dtype));
    }
    let inner = display.strip_prefix('[')?.strip_suffix(']')?.trim();
    if inner.is_empty() {
        return Some((0, "List(Null)".into()));
    }
    let (parts, rest) = split_expressions(display.strip_prefix('[')?);
    if !rest.is_empty() || parts.is_empty() {
        return None;
    }
    if parts.iter().all(|part| is_display_scalar(part)) {
        Some((parts.len(), "List(Unknown)".into()))
    } else {
        None
    }
}

// Polars exposes these built-ins in explain(), but its visitor omits their
// operands. Recover only displayed expressions whose operands can be identified.
fn recover_builtin(
    display: &str,
    scope: &[FieldSchema],
    nodes: &mut Vec<ExprNode>,
    depth: usize,
    requires_list: bool,
) -> Option<ExprId> {
    if depth == 64 {
        return None;
    }
    let display = display.trim();
    let node = if display == "len()" {
        ExprNode::Len
    } else if display == "element()" {
        ExprNode::Element
    } else if let Some((left, op, right)) = displayed_binary(display) {
        ExprNode::BinaryExpr {
            left: recover_builtin(left, scope, nodes, depth + 1, false)?,
            op: format!("Operator.{op}"),
            right: recover_builtin(right, scope, nodes, depth + 1, false)?,
        }
    } else if let Some(name) = displayed_column(display) {
        scope
            .iter()
            .any(|field| field.name == name)
            .then_some(ExprNode::Column(name))?
    } else if display == "Series" {
        // Polars elides the literal's contents and dtype in the plan display.
        ExprNode::Literal {
            value: display.into(),
            dtype: String::new(),
            is_series: true,
            known_len: None,
            non_null: Some(false),
            all_null: false,
        }
    } else if let Ok(items) = serde_json::from_str::<Vec<Value>>(display) {
        ExprNode::Literal {
            value: display.into(),
            dtype: "List(Unknown)".into(),
            is_series: false,
            known_len: Some(items.len()),
            non_null: Some(true),
            all_null: false,
        }
    } else if is_display_scalar(display) {
        ExprNode::Literal {
            value: display.into(),
            dtype: displayed_literal_dtype(display).into(),
            is_series: false,
            known_len: None,
            non_null: Some(display.rsplit(": ").next() != Some("null")),
            all_null: false,
        }
    } else {
        let mut nesting = 0usize;
        let mut open = None;
        let mut end = None;
        for (position, ch) in punctuation(display) {
            match ch {
                '(' | '[' | '{' => {
                    if nesting == 0 {
                        open = (ch == '(').then_some(position);
                    }
                    nesting += 1;
                }
                ')' | ']' | '}' => {
                    nesting = nesting.checked_sub(1)?;
                    if nesting == 0 {
                        end = (ch == ')').then_some(position + 1);
                    }
                }
                _ => {}
            }
        }
        let open = open?;
        if nesting != 0 || end != Some(display.len()) {
            return None;
        }
        if open == 0 {
            return recover_builtin(
                display.get(1..)?.strip_suffix(')')?,
                scope,
                nodes,
                depth + 1,
                requires_list,
            );
        }
        let (receiver, method) = display[..open].rsplit_once('.')?;
        let arguments = display[open + 1..].strip_suffix(')')?;
        let (receiver, namespace) = receiver
            .rsplit_once('.')
            .filter(|(_, suffix)| {
                matches!(*suffix, "bin" | "cat" | "str" | "list" | "arr" | "array")
            })
            .map_or((receiver, ""), |(receiver, namespace)| {
                (receiver, namespace)
            });
        let expr = recover_builtin(receiver, scope, nodes, depth + 1, namespace == "list")?;
        let mut positional_arg = |display: &str| {
            let start = nodes.len();
            recover_builtin(display, scope, nodes, depth + 1, false).unwrap_or_else(|| {
                nodes.truncate(start);
                nodes.push(ExprNode::Opaque {
                    description: "unrecognized positional argument".into(),
                    referenced_columns: named_columns(display),
                });
                start
            })
        };

        match (namespace, method, arguments) {
            ("", "int_range" | "repeat", arguments) => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [end] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                ExprNode::Function {
                    name: if method == "int_range" {
                        "RangeFunction.IntRange".into()
                    } else {
                        method.into()
                    },
                    args: vec![expr, recover_builtin(end, scope, nodes, depth + 1, false)?],
                    height: FunctionHeight::Generating,
                    options: None,
                }
            }
            ("", "cast" | "strict_cast", dtype) => ExprNode::Cast {
                source_dtype: None,
                options: None,
                expr,
                dtype: dtype.into(),
            },
            ("", "alias", name) if quoted(name).is_some_and(|(_, end)| end == name.len()) => {
                return Some(expr)
            }
            (
                "",
                "implode" | "first" | "last" | "first_non_null" | "last_non_null" | "sum" | "mean"
                | "median" | "product" | "count" | "len" | "null_count" | "n_unique"
                | "approx_n_unique" | "arg_min" | "arg_max" | "nan_min" | "nan_max",
                "",
            )
            | ("", "item", "" | "allow_empty=true" | "allow_empty=false")
            | (
                "",
                "min" | "max",
                ""
                | "propagate_nulls"
                | "ignore_nulls"
                | "propagate_nulls=true"
                | "propagate_nulls=false"
                | "ignore_nulls=true"
                | "ignore_nulls=false",
            )
            | ("", "std" | "var" | "skew" | "kurtosis" | "entropy", _) => ExprNode::Agg {
                name: method.into(),
                args: vec![expr],
            },
            ("", "has_nulls", "") => ExprNode::Agg {
                name: "BooleanFunction.HasNulls".into(),
                args: vec![expr],
            },
            ("", "quantile", arguments) => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                let [quantile] = parts.as_slice() else {
                    return None;
                };
                if !rest.is_empty() {
                    return None;
                }
                ExprNode::Agg {
                    name: method.into(),
                    args: vec![expr, positional_arg(quantile)],
                }
            }
            ("", "any_ignore_nulls" | "all_ignore_nulls" | "any" | "all", arguments) => {
                let name = match (method, arguments) {
                    ("any_ignore_nulls", "") | ("any", "ignore_nulls" | "ignore_nulls=true") => {
                        "BooleanFunction.Any"
                    }
                    ("all_ignore_nulls", "") | ("all", "ignore_nulls" | "ignore_nulls=true") => {
                        "BooleanFunction.All"
                    }
                    ("any", "" | "ignore_nulls=false") => "BooleanFunction.Any(ignore_nulls=false)",
                    ("all", "" | "ignore_nulls=false") => "BooleanFunction.All(ignore_nulls=false)",
                    _ => return None,
                };
                ExprNode::Agg {
                    name: name.into(),
                    args: vec![expr],
                }
            }
            (
                "",
                "abs" | "reverse" | "unique" | "unique_stable" | "drop_nulls" | "drop_nans",
                "",
            ) => ExprNode::Function {
                name: method.into(),
                args: vec![expr],
                height: match method {
                    "abs" => FunctionHeight::Elementwise,
                    "reverse" => FunctionHeight::Preserving,
                    _ => FunctionHeight::Changing,
                },
                options: None,
            },
            ("", "sort", direction @ ("asc" | "desc")) => ExprNode::Sort {
                expr,
                descending: direction == "desc",
                nulls_last: None,
            },
            ("", "filter", predicate) => ExprNode::Filter {
                input: expr,
                by: recover_builtin(predicate, scope, nodes, depth + 1, false)?,
            },
            ("", "get" | "gather", index) => ExprNode::Gather {
                expr,
                idx: positional_arg(index),
                scalar: method == "get",
            },
            ("", "slice", arguments) => {
                let (parts, rest) = split_expressions(arguments);
                if !rest.is_empty() {
                    return None;
                }
                let [offset, length] = parts.as_slice() else {
                    return None;
                };
                ExprNode::Slice {
                    input: expr,
                    offset: positional_arg(offset.strip_prefix("offset=")?),
                    length: positional_arg(length.strip_prefix("length=")?),
                }
            }
            ("", "shift" | "shift_and_fill", arguments) => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.len() != if method == "shift" { 1 } else { 2 } {
                    return None;
                }
                ExprNode::Function {
                    name: method.into(),
                    args: std::iter::once(expr)
                        .chain(parts.into_iter().map(positional_arg))
                        .collect(),
                    height: FunctionHeight::Preserving,
                    options: None,
                }
            }
            ("", "gather_every", "") => ExprNode::Function {
                name: method.into(),
                args: vec![expr],
                height: FunctionHeight::Changing,
                options: None,
            },
            ("list", "sort" | "drop_nulls", "") => ExprNode::Function {
                name: if method == "sort" {
                    "ListFunction.Sort"
                } else {
                    "ListFunction.DropNulls"
                }
                .into(),
                args: vec![expr],
                height: FunctionHeight::Elementwise,
                options: None,
            },
            ("list", "slice" | "gather_every", arguments) => {
                let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                if !rest.is_empty() || parts.len() != 2 {
                    return None;
                }
                ExprNode::Function {
                    name: if method == "slice" {
                        "ListFunction.Slice"
                    } else {
                        "ListFunction.GatherEvery"
                    }
                    .into(),
                    args: std::iter::once(expr)
                        .chain(parts.into_iter().map(positional_arg))
                        .collect(),
                    height: FunctionHeight::Elementwise,
                    options: None,
                }
            }
            ("list", "concat", "") => {
                let ExprNode::Column(name) = &nodes[expr] else {
                    return None;
                };
                let field = scope.iter().find(|field| field.name == *name)?;
                ExprNode::ConcatList {
                    args: vec![expr],
                    length_args: if field.dtype.starts_with("List(") {
                        vec![expr]
                    } else {
                        vec![]
                    },
                }
            }
            ("", "over", arguments) => {
                // The display omits mapping. A list operation on a windowed
                // scalar column must use Join. Otherwise keep the effects of
                // all possible mappings under the surrounding Inferred node.
                let must_join = requires_list
                    && matches!(&nodes[expr], ExprNode::Column(name) if scope.iter().any(|field| {
                        field.name == *name && !field.dtype.starts_with("List(")
                            && !matches!(field.dtype.as_str(), "Unknown" | "Object")
                    }));
                let (partitions, tail) = split_expressions(
                    arguments
                        .strip_prefix("partition_by: ")
                        .unwrap_or(arguments)
                        .strip_prefix('[')?,
                );
                let partition_by = partitions
                    .into_iter()
                    .map(|arg| recover_builtin(arg, scope, nodes, depth + 1, false))
                    .collect::<Option<_>>()?;
                let order_by = if tail.is_empty() {
                    Vec::new()
                } else {
                    vec![recover_builtin(
                        tail.strip_prefix(", order_by: ")?,
                        scope,
                        nodes,
                        depth + 1,
                        false,
                    )?]
                };
                ExprNode::Window {
                    function: expr,
                    partition_by,
                    order_by,
                    order_options: None,
                    join_mapping: true,
                    explode_mapping: !must_join,
                    rolling: false,
                }
            }
            ("list", "agg", arg) => {
                // Both versions serialize list.agg as Eval/ListAgg, but
                // their visitors omit the receiver and evaluation expression.
                let start = nodes.len();
                let function =
                    recover_builtin(arg, scope, nodes, depth + 1, false).unwrap_or_else(|| {
                        nodes.truncate(start);
                        nodes.push(ExprNode::Opaque {
                            description: "unrecognized list aggregation".into(),
                            referenced_columns: named_columns(arg),
                        });
                        start
                    });
                ExprNode::ListAgg {
                    input: expr,
                    function,
                }
            }
            ("list" | "arr" | "array", "eval" | "agg", arg) if named_columns(arg).is_empty() => {
                let operation = match arg {
                    "element().unique()" => "Unique",
                    "element().unique_stable()" => "Unique(stable)",
                    "element().reverse()" => "Reverse",
                    "element().n_unique()" => "NUnique",
                    "element().null_count()" => "NullCount",
                    "element().any_ignore_nulls()" => "Any",
                    "element().all_ignore_nulls()" => "All",
                    _ => "Eval",
                };
                let prefix = if namespace == "list" {
                    "ListFunction"
                } else {
                    "ArrayFunction"
                };
                ExprNode::Function {
                    options: None,
                    name: format!("{prefix}.{operation}"),
                    args: vec![expr],
                    height: FunctionHeight::Elementwise,
                }
            }
            ("bin" | "cat" | "str", _, arguments) => {
                let name = match (namespace, method) {
                    ("str", "to_integer") => "StringFunction.ToInteger".into(),
                    ("str", "contains") => "StringFunction.Contains".into(),
                    ("str", "to_uppercase") => "StringFunction.Uppercase".into(),
                    ("str", "to_lowercase") => "StringFunction.Lowercase".into(),
                    ("str", _) => return None,
                    _ => format!("{namespace}.{method}"),
                };
                let mut args = vec![expr];
                if !arguments.is_empty() {
                    let (parts, rest) = split_expressions(arguments.strip_prefix('[')?);
                    if !rest.is_empty() {
                        return None;
                    }
                    for arg in parts {
                        args.push(recover_builtin(arg, scope, nodes, depth + 1, false)?);
                    }
                }
                ExprNode::Function {
                    options: None,
                    name,
                    args,
                    height: FunctionHeight::Elementwise,
                }
            }
            _ => return None,
        }
    };
    let id = nodes.len();
    nodes.push(node);
    Some(id)
}

fn displayed_binary(display: &str) -> Option<(&str, &str, &str)> {
    let mut nesting = 0usize;
    let mut best: Option<(u8, usize, &'static str, &str)> = None;
    for (index, ch) in punctuation(display) {
        match ch {
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => nesting = nesting.checked_sub(1)?,
            ' ' if nesting == 0 => {
                let Some((op_tok, right)) = display[index + 1..].split_once(' ') else {
                    continue;
                };
                let (prec, op) = match op_tok {
                    "|" => (1, "Or"),
                    "^" => (1, "Xor"),
                    "&" => (2, "And"),
                    "==" => (3, "Eq"),
                    "!=" => (3, "NotEq"),
                    "==v" => (3, "EqValidity"),
                    "!=v" => (3, "NotEqValidity"),
                    ">" => (3, "Gt"),
                    ">=" => (3, "GtEq"),
                    "<" => (3, "Lt"),
                    "<=" => (3, "LtEq"),
                    "+" => (4, "Plus"),
                    "-" => (4, "Minus"),
                    "*" => (5, "Multiply"),
                    "/" => (5, "TrueDivide"),
                    "//" => (5, "FloorDivide"),
                    "%" => (5, "Modulus"),
                    _ => continue,
                };
                // Pick lowest precedence; ties broken right-to-left (left-associative).
                if best.is_none_or(|(best_prec, ..)| prec <= best_prec) {
                    best = Some((prec, index, op, right));
                }
            }
            _ => {}
        }
    }
    if nesting != 0 {
        return None;
    }
    best.map(|(_, index, op, right)| (&display[..index], op, right))
}

fn is_date_literal(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
}

fn is_time_literal(text: &str) -> bool {
    let (hms, frac) = match text.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (text, None),
    };
    let b = hms.as_bytes();
    b.len() == 8
        && b[2] == b':'
        && b[5] == b':'
        && b[0..2].iter().all(u8::is_ascii_digit)
        && b[3..5].iter().all(u8::is_ascii_digit)
        && b[6..8].iter().all(u8::is_ascii_digit)
        && frac.is_none_or(|f| !f.is_empty() && f.bytes().all(|c| c.is_ascii_digit()))
}

fn is_datetime_literal(text: &str) -> bool {
    let Some((date_part, rest)) = text.split_once(' ').or_else(|| text.split_once('T')) else {
        return false;
    };
    if !is_date_literal(date_part) {
        return false;
    }
    let (time_part, tz_part) = match rest.split_once(' ') {
        Some((t, tz)) => (t, Some(tz)),
        None => (rest, None),
    };
    if let Some(tz) = tz_part {
        let valid_tz = !tz.is_empty()
            && tz.bytes().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'+' | b':')
            })
            && (tz.as_bytes()[0].is_ascii_alphabetic()
                || ((tz.starts_with('+') || tz.starts_with('-'))
                    && tz.len() >= 3
                    && tz.as_bytes()[1].is_ascii_digit()));
        if !valid_tz {
            return false;
        }
    }
    let time_part = time_part.strip_suffix('Z').unwrap_or(time_part);
    is_time_literal(time_part)
}

fn is_duration_literal(text: &str) -> bool {
    let text = text.strip_prefix('-').unwrap_or(text);
    for unit in ["ns", "us", "ms", "s", "m", "h", "d", "w"] {
        if let Some(num) = text.strip_suffix(unit) {
            return !num.is_empty() && num.bytes().all(|c| c.is_ascii_digit());
        }
    }
    false
}

fn is_single_quoted_string(text: &str) -> bool {
    if quoted(text).is_some_and(|(_, end)| end == text.len()) {
        return true;
    }
    text.len() >= 2
        && text.starts_with('"')
        && text.ends_with('"')
        && punctuation(text).next().is_none()
}

fn displayed_literal_dtype(display: &str) -> &'static str {
    if let Some(rest) = display.strip_prefix("dyn ") {
        if let Some((kind, _)) = rest.split_once(": ") {
            return match kind {
                "int" => "Int128",
                "float" => "Float64",
                "str" => "String",
                _ => "",
            };
        }
    }
    if display.starts_with("b\"") && is_single_quoted_string(&display[1..]) {
        return "Binary";
    }
    if is_single_quoted_string(display) {
        return "String";
    }
    if is_date_literal(display) {
        return "Date";
    }
    if is_time_literal(display) {
        return "Time";
    }
    if is_datetime_literal(display) {
        return "Datetime";
    }
    if is_duration_literal(display) {
        return "Duration";
    }
    let value = display.rsplit(": ").next().unwrap_or(display);
    if value.parse::<i128>().is_ok() {
        "Int128"
    } else if value.parse::<f64>().is_ok() {
        "Float64"
    } else if matches!(value, "true" | "false") {
        "Boolean"
    } else if value == "null" {
        "Null"
    } else {
        ""
    }
}

fn is_display_scalar(display: &str) -> bool {
    let text = display.strip_prefix('b').unwrap_or(display);
    if is_single_quoted_string(text) {
        return true;
    }
    if is_date_literal(display)
        || is_time_literal(display)
        || is_datetime_literal(display)
        || is_duration_literal(display)
    {
        return true;
    }
    let value = display
        .strip_prefix("dyn ")
        .and_then(|typed| typed.split_once(": "))
        .map_or(display, |(_, value)| value);
    matches!(value, "null" | "true" | "false") || value.parse::<f64>().is_ok()
}

fn quoted(text: &str) -> Option<(String, usize)> {
    let mut stream = serde_json::Deserializer::from_str(text).into_iter::<String>();
    let name = stream.next()?.ok()?;
    Some((name, stream.byte_offset()))
}

fn named_columns(mut expr: &str) -> Vec<String> {
    let mut columns = Vec::new();
    while let Some(pos) = expr.find('"') {
        let is_column = expr[..pos].ends_with("col(");
        let Some((name, len)) = quoted(&expr[pos..]) else {
            if !is_column {
                if let Some((end, _)) = punctuation(&expr[pos..]).next() {
                    expr = &expr[pos + end..];
                    continue;
                }
            }
            break;
        };
        expr = &expr[pos + len..];
        if is_column && expr.starts_with(')') {
            columns.push(name);
        }
    }
    columns
}

#[cfg(test)]
mod display_tests {
    use super::punctuation;

    #[test]
    fn unbalanced_suffix_invalidates_preceding_operator_lines() {
        for suffix in ["extra]", "[unterminated", "\"unterminated"] {
            let plan = format!("FILTER col(\"x\").python_udf()\nParquet SCAN [{suffix}]\n");
            assert!(super::expression_lines(&plan, &Default::default()).is_none());
        }
    }

    #[test]
    fn unescaped_closing_bracket_in_a_path_makes_filter_ordinal_ambiguous() {
        let plan = "Parquet SCAN [part]\nFILTER col(\"a\").python_udf()\nend.parquet]\nPROJECT */1 COLUMNS\nFILTER col(\"b\").python_udf()";
        assert!(super::explained_operands(
            plan,
            super::ExplainScope::Operator {
                label: "FILTER ",
                ordinal: 0,
                expected: 1
            },
            (&Default::default(), &[]),
            "a",
            &[".python_udf("],
            &[super::FieldSchema {
                name: "a".into(),
                dtype: "Int64".into(),
                children: vec![],
            }],
            (1, true),
        )
        .is_none());
    }

    #[test]
    fn scoped_filter_matches_literal_output_with_an_empty_column_operand() {
        let field = super::FieldSchema {
            name: String::new(),
            dtype: "Boolean".into(),
            children: Vec::new(),
        };
        let recovered = super::explained_operands(
            r#"FILTER (true & col("").python_udf())"#,
            super::ExplainScope::Operator {
                label: "FILTER ",
                ordinal: 0,
                expected: 1,
            },
            (&Default::default(), &[]),
            "literal",
            &[".python_udf("],
            &[field],
            (1, false),
        )
        .unwrap();
        assert_eq!(recovered[0].1, [""]);
    }

    #[test]
    fn escaped_quote_and_escaped_backslash_have_different_line_boundaries() {
        let lines = |text: &str| punctuation(text).filter(|(_, ch)| *ch == '\n').count();
        assert_eq!(lines("\"a\\\"\nb\"\n"), 1);
        assert_eq!(lines("\"a\\\\\"\n\"b\"\n"), 2);
    }

    #[test]
    fn list_eval_parser_rejects_udfs_gather_every_and_ambiguous_struct_fields() {
        let scope = [
            super::FieldSchema {
                name: "xs".into(),
                dtype: "List(Int64)".into(),
                children: vec![],
            },
            super::FieldSchema {
                name: "arrs".into(),
                dtype: "List(Array(Int64, 2))".into(),
                children: vec![],
            },
            super::FieldSchema {
                name: "structs".into(),
                dtype: r#"List(Struct({"a": Int64, "bad)name": String}))"#.into(),
                children: vec![],
            },
        ];
        for rejected in [
            r#"col("xs").list.eval(element().python_udf())"#,
            r#"col("xs").list.eval(element().gather_every())"#,
            r#"col("arrs").list.eval(element().arr.get([dyn int: 5]))"#,
            r#"col("structs").list.eval(element().struct.field_by_name(bad)name)())"#,
            r#"col("xs").over(partition_by: [col("xs")]).list.eval(element())"#,
        ] {
            let mut nodes = Vec::new();
            assert!(
                super::recover_list_eval_exact(rejected, &scope, &mut nodes).is_none(),
                "expected rejection for {rejected}"
            );
        }
    }

    #[test]
    fn list_eval_parser_handles_regex_escapes_and_operator_precedence() {
        let scope = [super::FieldSchema {
            name: "xs".into(),
            dtype: "List(String)".into(),
            children: vec![],
        }];
        let mut nodes = Vec::new();
        let root = super::recover_list_eval_exact(
            r#"col("xs").list.eval(element().str.replace_all(["\s+", ""]))"#,
            &scope,
            &mut nodes,
        );
        assert!(root.is_some());

        // Precedence: `==` binds tighter than `&`, `&` binds tighter than `|`
        let (left, op, right) =
            super::displayed_binary(r#"element() == "a" | element() == "b" & element() != "c""#)
                .unwrap();
        assert_eq!(op, "Or");
        assert_eq!(left, r#"element() == "a""#);
        assert_eq!(right, r#"element() == "b" & element() != "c""#);
    }
}
