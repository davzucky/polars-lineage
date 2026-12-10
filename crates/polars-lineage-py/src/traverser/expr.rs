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
                let mut nodes = Vec::new();
                let exact = recover_fixed_list_eval(&display, scope, &mut nodes);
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
        ListAgg { input, function } => {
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

fn collect_struct_field_tokens(field: &FieldSchema, tokens: &mut BTreeSet<(String, String)>) {
    let mut stack = vec![field];
    while let Some(current) = stack.pop() {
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
    while let Some(field) = stack.pop() {
        for child in &field.children {
            if (child.name.contains("\")") || child.name.contains(['\n', '\r']))
                && (plan.contains(&format!("field(\"{}\")", child.name))
                    || plan.contains(&format!("field_by_name({})", child.name)))
            {
                return true;
            }
            stack.push(child);
        }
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

// The visitor stops at Eval on both supported Polars versions. Only promote
// complete fixed-collection displays whose receiver and body we can reconstruct.
fn recover_fixed_list_eval(
    display: &str,
    scope: &[FieldSchema],
    nodes: &mut Vec<ExprNode>,
) -> Option<ExprId> {
    let (receiver, body, agg) = display
        .rsplit_once(".list.agg(")
        .map(|(r, b)| (r, b, true))
        .or_else(|| {
            display
                .rsplit_once(".list.eval(")
                .map(|(r, b)| (r, b, false))
        })?;
    let body = body.strip_suffix(')')?;
    let (input, dtype) = recover_collection(receiver, scope, nodes, 0)?;
    let projected = matches!(nodes[input], ExprNode::Column(_));
    if projected && body == "element().reverse()" && !agg {
        // The ordinary reverse recovery also models ordering of variable-width lists.
        return None;
    }
    let element_type = dtype.strip_prefix("List(")?.strip_suffix(')')?;
    if !agg && matches!(body, "element().unique_stable()" | "element().unique()") {
        nodes.push(ExprNode::Function {
            name: if body.contains("stable") {
                "ListFunction.Unique(stable)"
            } else {
                "ListFunction.Unique"
            }
            .into(),
            args: vec![input],
            options: None,
            height: FunctionHeight::Elementwise,
        });
        return Some(nodes.len() - 1);
    }
    let element = nodes.len();
    nodes.push(ExprNode::Element);
    let get_index = body
        .strip_prefix("element().get(")
        .and_then(|s| s.strip_suffix(')'))
        .and_then(|s| s.parse::<i64>().ok());
    let function = match body {
        _ if body.starts_with("element().strict_cast(String) + ") => {
            let text = body.strip_prefix("element().strict_cast(String) + ")?;
            // Polars displays physical newlines inside literals. Require exactly one string argument.
            let literal = serde_json::from_str::<String>(&text.replace('\n', "\\n"))
                .ok()
                .or_else(|| {
                    // describe_plan also prints verbatim quotes inside multiline literals.
                    let raw = text.strip_prefix('"')?.strip_suffix('"')?;
                    raw.char_indices()
                        .all(|(i, c)| {
                            c != '"' || raw[i + 1..].trim_start_matches('"').starts_with('\n')
                        })
                        .then(|| raw.to_owned())
                })?;
            let cast = nodes.len();
            nodes.push(ExprNode::Cast {
                expr: element,
                source_dtype: Some(element_type.into()),
                dtype: "String".into(),
                options: Some(0),
            });
            nodes.push(ExprNode::Literal {
                value: literal,
                dtype: "String".into(),
                is_series: false,
                non_null: Some(true),
                known_len: None,
                all_null: false,
            });
            nodes.push(ExprNode::BinaryExpr {
                left: cast,
                right: cast + 1,
                op: "Plus".into(),
            });
            nodes.len() - 1
        }
        _ if get_index.is_some() => {
            let idx = nodes.len();
            nodes.push(ExprNode::Literal {
                value: get_index?.to_string(),
                dtype: "Int64".into(),
                non_null: Some(true),
                known_len: None,
                is_series: false,
                all_null: false,
            });
            nodes.push(ExprNode::Gather {
                expr: element,
                idx,
                scalar: true,
            });
            nodes.len() - 1
        }
        _ if !agg && is_display_scalar(body) => {
            let literal = recover_builtin(body, scope, nodes, 0, false)?;
            nodes.push(ExprNode::Function {
                name: "ListEvalBroadcast".into(),
                args: vec![element, literal],
                height: FunctionHeight::Elementwise,
                options: None,
            });
            nodes.len() - 1
        }
        "element().is_null()" | "element().list.length()" => {
            nodes.push(ExprNode::Function {
                name: if body.ends_with("is_null()") {
                    "BooleanFunction.IsNull"
                } else {
                    "ListFunction.Length"
                }
                .into(),
                args: vec![element],
                height: FunctionHeight::Elementwise,
                options: None,
            });
            nodes.len() - 1
        }
        _ if body.starts_with("element().fill_null([") => {
            let literal = body
                .strip_prefix("element().fill_null([")?
                .strip_suffix("])")?;
            if !is_display_scalar(literal) {
                return None;
            }
            let literal = recover_builtin(literal, scope, nodes, 0, false)?;
            nodes.push(ExprNode::Function {
                name: "fill_null".into(),
                args: vec![element, literal],
                height: FunctionHeight::Elementwise,
                options: None,
            });
            nodes.len() - 1
        }
        _ if body.starts_with("element().alias(") => {
            let rest = body.strip_prefix("element().alias(")?;
            let (first, end) = quoted(rest)?;
            let arg = rest[end..]
                .strip_prefix(").as_struct([")?
                .strip_suffix("])")?;
            let (literal, alias) = arg.split_once(".alias(")?;
            let (second, end) = quoted(alias)?;
            if &alias[end..] != ")" || !is_display_scalar(literal) || first == second {
                return None;
            }
            let literal = recover_builtin(literal, scope, nodes, 0, false)?;
            nodes.push(ExprNode::Struct {
                fields: vec![
                    NamedExpr {
                        output_name: first,
                        expr: element,
                    },
                    NamedExpr {
                        output_name: second,
                        expr: literal,
                    },
                ],
            });
            nodes.len() - 1
        }
        "len()" | "element().len()" if !agg => {
            nodes.push(ExprNode::Len);
            nodes.len() - 1
        }
        "element()" => element,
        "element().reverse()" => {
            nodes.push(ExprNode::Function {
                name: "reverse".into(),
                args: vec![element],
                options: None,
                height: FunctionHeight::Preserving,
            });
            nodes.len() - 1
        }
        "element().first()"
        | "element().last()"
        | "element().min()"
        | "element().max()"
        | "element().sum()"
        | "element().mean()"
        | "element().arg_min()"
        | "element().arg_max()"
        | "element().null_count()" => {
            nodes.push(ExprNode::Agg {
                name: body.strip_prefix("element().")?.strip_suffix("()")?.into(),
                args: vec![element],
            });
            nodes.len() - 1
        }
        _ if [
            "element().arr.get(",
            "element().array.get(",
            "element().list.concat(",
        ]
        .iter()
        .any(|prefix| body.starts_with(prefix)) =>
        {
            let (prefix, arg) = body.strip_suffix("])")?.split_once("([")?;
            let n = arg
                .strip_prefix("dyn int: ")
                .unwrap_or(arg)
                .parse::<i64>()
                .ok()?;
            let lit = nodes.len();
            nodes.push(ExprNode::Literal {
                value: n.to_string(),
                dtype: "Int64".into(),
                non_null: Some(true),
                known_len: None,
                is_series: false,
                all_null: false,
            });
            nodes.push(match prefix {
                "element().arr.get" | "element().array.get"
                    if element_type
                        .strip_prefix("Array(")
                        .and_then(|s| s.strip_suffix(')'))
                        .and_then(|s| match s.rsplit_once(", shape=(") {
                            Some((_, shape)) => shape.split(',').next(),
                            None => s.rsplit_once(", ").map(|(_, width)| width),
                        })
                        .and_then(|width| width.parse::<i64>().ok())
                        .is_some_and(|width| (-width..width).contains(&n)) =>
                {
                    ExprNode::Function {
                        name: "ArrayFunction.Get".into(),
                        args: vec![element, lit],
                        options: None,
                        height: FunctionHeight::Elementwise,
                    }
                }
                "element().list.concat" => ExprNode::ConcatList {
                    args: vec![element, lit],
                    length_args: if element_type.starts_with("List(") {
                        vec![element]
                    } else {
                        vec![]
                    },
                },
                _ => return None,
            });
            nodes.len() - 1
        }
        _ => {
            let start = nodes.len();
            let function = recover_builtin(body, scope, nodes, 0, false)?;
            let tree = &nodes[start..];
            if !tree.iter().any(|node| matches!(node, ExprNode::Element))
                || !tree.iter().all(ExprNode::is_scalar_element_operation)
            {
                return None;
            }
            function
        }
    };
    nodes.push(ExprNode::ListAgg { input, function });
    if projected
        && !agg
        && nodes[function].is_scalar_element_operation()
        && !matches!(nodes[function], ExprNode::Element)
    {
        nodes.push(ExprNode::Function {
            name: "ListEvalPointwise".into(),
            args: vec![input, nodes.len() - 1],
            options: None,
            height: FunctionHeight::Elementwise,
        });
    } else if let ExprNode::Column(name) = &nodes[input] {
        // Only the analyzer knows whether a projected column has fixed slots.
        nodes.push(ExprNode::Inferred {
            expr: nodes.len() - 1,
            null_inputs: Some(vec![name.clone()]),
        });
    }
    if !agg
        && (get_index.is_some() || matches!(nodes[function], ExprNode::Agg { .. } | ExprNode::Len))
    {
        nodes.push(ExprNode::Function {
            name: "ListEvalSingleton".into(),
            args: vec![input, nodes.len() - 1],
            options: None,
            height: FunctionHeight::Elementwise,
        });
    }
    Some(nodes.len() - 1)
}

// Track the collection type while rebuilding concat so an array inside a list
// contributes one element, and a list inside a list contributes its elements.
fn recover_collection(
    display: &str,
    scope: &[FieldSchema],
    nodes: &mut Vec<ExprNode>,
    depth: usize,
) -> Option<(ExprId, String)> {
    if depth >= 64 {
        return None;
    }
    if let Some(name) = displayed_column(display) {
        let dtype = scope.iter().find(|field| field.name == name)?.dtype.clone();
        nodes.push(ExprNode::Column(name));
        return Some((nodes.len() - 1, dtype));
    }
    if let Some(receiver) = display.strip_suffix(".list.sort()") {
        let (input, dtype) = recover_collection(receiver, scope, nodes, depth + 1)?;
        dtype.strip_prefix("List(")?;
        nodes.push(ExprNode::Function {
            name: "ListFunction.Sort".into(),
            args: vec![input],
            options: None,
            height: FunctionHeight::Elementwise,
        });
        return Some((nodes.len() - 1, dtype));
    }
    if let Some(receiver) = display.strip_suffix(".list.eval(element().reverse())") {
        let (input, dtype) = recover_collection(receiver, scope, nodes, depth + 1)?;
        if !dtype.starts_with("List(") || matches!(nodes[input], ExprNode::Column(_)) {
            return None;
        }
        nodes.push(ExprNode::Function {
            name: "ListFunction.Reverse".into(),
            args: vec![input],
            options: None,
            height: FunctionHeight::Elementwise,
        });
        return Some((nodes.len() - 1, dtype));
    }
    if display == "null" {
        nodes.push(ExprNode::Literal {
            value: "None".into(),
            dtype: "Null".into(),
            non_null: Some(false),
            known_len: None,
            is_series: false,
            all_null: false,
        });
        return Some((nodes.len() - 1, "Null".into()));
    }
    let mut level = 0usize;
    let mut dot = None;
    for (pos, c) in punctuation(display) {
        match c {
            '(' | '[' | '{' => level += 1,
            ')' | ']' | '}' => level = level.checked_sub(1)?,
            '.' if level == 0 => dot = Some(pos),
            _ => {}
        }
    }
    if level != 0 {
        return None;
    }
    if display == "[]" {
        nodes.push(ExprNode::Literal {
            value: "[]".into(),
            dtype: "List(Null)".into(),
            non_null: Some(true),
            known_len: Some(0),
            is_series: false,
            all_null: false,
        });
        return Some((nodes.len() - 1, "List(Null)".into()));
    }
    if let Some(pos) = dot {
        let (receiver, method) = display.split_at(pos);
        if let Some((op, literal)) = method.strip_suffix("])").and_then(|s| s.split_once("([")) {
            if matches!(op, ".repeat_by" | ".shift") {
                let receiver = if op == ".shift" {
                    receiver.strip_suffix(".list")?
                } else {
                    receiver
                };
                let n = literal
                    .strip_prefix("dyn int: ")
                    .unwrap_or(literal)
                    .parse::<i64>()
                    .ok()?;
                let (input, dtype) = recover_collection(receiver, scope, nodes, depth + 1)?;
                let count = nodes.len();
                nodes.push(ExprNode::Literal {
                    value: n.to_string(),
                    dtype: "Int64".into(),
                    non_null: Some(true),
                    known_len: None,
                    is_series: false,
                    all_null: false,
                });
                nodes.push(ExprNode::Function {
                    name: if op == ".shift" {
                        "ListFunction.Shift"
                    } else {
                        "repeat_by"
                    }
                    .into(),
                    args: vec![input, count],
                    height: FunctionHeight::Elementwise,
                    options: None,
                });
                return Some((
                    count + 1,
                    if op == ".shift" {
                        dtype
                    } else {
                        format!("List({dtype})")
                    },
                ));
            }
        }
        if let Some(target) = method
            .strip_prefix(".strict_cast(")
            .or_else(|| method.strip_prefix(".cast("))
            .and_then(|s| s.strip_suffix(')'))
        {
            let (expr, source) = recover_collection(receiver, scope, nodes, depth + 1)?;
            nodes.push(ExprNode::Cast {
                expr,
                source_dtype: Some(source),
                dtype: target.into(),
                options: Some(if method.starts_with(".strict_cast") {
                    0
                } else {
                    1
                }),
            });
            return Some((nodes.len() - 1, target.into()));
        }
        if let Some(other) = method
            .strip_prefix(".fill_null([")
            .and_then(|s| s.strip_suffix("])"))
        {
            let (expr, source) = recover_collection(receiver, scope, nodes, depth + 1)?;
            let (fallback, ty) = recover_collection(other, scope, nodes, depth + 1)?;
            if source != ty {
                return None;
            }
            nodes.push(ExprNode::Function {
                name: "fill_null".into(),
                args: vec![expr, fallback],
                height: FunctionHeight::Elementwise,
                options: None,
            });
            return Some((nodes.len() - 1, source));
        }
    }
    if let Some(mask) = display
        .strip_prefix("when(")
        .filter(|_| dot.is_some_and(|i| display[i..].starts_with(".otherwise(")))
    {
        // Consume each complete argument, ignoring nested calls and quoted delimiters.
        let argument = |start: usize| {
            let mut depth = 0usize;
            punctuation(&mask[start..]).find_map(|(i, ch)| match ch {
                '(' => {
                    depth += 1;
                    None
                }
                ')' if depth == 0 => Some(start + i),
                ')' => {
                    depth -= 1;
                    None
                }
                _ => None,
            })
        };
        let pred_end = argument(0)?;
        let then = ").then(";
        let other = ").otherwise(";
        mask[pred_end..].strip_prefix(then)?;
        let arm_start = pred_end + then.len();
        let arm_end = argument(arm_start)?;
        let fallback = mask[arm_end..].strip_prefix(other)?.strip_suffix(')')?;
        let (predicate, _) = recover_collection(&mask[..pred_end], scope, nodes, depth + 1)?;
        let (truthy, ty) = recover_collection(&mask[arm_start..arm_end], scope, nodes, depth + 1)?;
        let (falsy, dtype) = if let Some(dtype) = fallback
            .strip_prefix("null.cast(")
            .and_then(|s| s.strip_suffix(')'))
        {
            if dtype != ty && ty != "List(Null)" {
                return None;
            }
            nodes.push(ExprNode::Literal {
                value: "None".into(),
                dtype: dtype.into(),
                non_null: Some(false),
                known_len: None,
                is_series: false,
                all_null: false,
            });
            (nodes.len() - 1, dtype.to_owned())
        } else {
            let (other, dtype) = recover_collection(fallback, scope, nodes, depth + 1)?;
            if dtype != ty && ty != "List(Null)" && dtype != "List(Null)" {
                return None;
            }
            (other, dtype)
        };
        nodes.push(ExprNode::Ternary {
            predicate,
            truthy,
            falsy,
        });
        return Some((nodes.len() - 1, dtype));
    }
    let (prefix, args) = display.split_at(dot?);
    let args = args.strip_prefix('.')?.strip_suffix(')')?;
    let (recv, ns) = prefix.rsplit_once('.')?;
    let array = match ns {
        "arr" | "array" => true,
        "list" => false,
        _ => return None,
    };
    let args = args.strip_prefix("concat(")?;
    let mut operands = vec![recv];
    if !args.is_empty() {
        let (parts, rest) = split_expressions(args.strip_prefix('[')?);
        if !rest.is_empty() {
            return None;
        }
        operands.extend(parts);
    }
    let mut ids = Vec::new();
    let mut inner = None;
    let mut length_args = Vec::new();
    for op in operands {
        let (id, ty) = recover_collection(op, scope, nodes, depth + 1)?;
        // A flattened operand or heterogeneous arguments need Polars' resolved dtype.
        let ty = if !array && ty.starts_with("List(") {
            length_args.push(id);
            ty.strip_prefix("List(")?.strip_suffix(')')?.to_owned()
        } else {
            ty
        };
        if (array && ty.starts_with("Array(")) || inner.as_ref().is_some_and(|prior| prior != &ty) {
            return None;
        }
        inner = Some(ty);
        ids.push(id);
    }
    let ty = inner?;
    let dtype = if array {
        format!("Array({ty}, {})", ids.len())
    } else {
        format!("List({ty})")
    };
    nodes.push(if array {
        ExprNode::ConcatArray {
            args: ids,
            array_args: vec![],
        }
    } else {
        ExprNode::ConcatList {
            args: ids,
            length_args,
        }
    });
    Some((nodes.len() - 1, dtype))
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
    let mut binary = None;
    for (index, ch) in punctuation(display) {
        match ch {
            '(' | '[' | '{' => nesting += 1,
            ')' | ']' | '}' => nesting = nesting.checked_sub(1)?,
            ' ' if nesting == 0 && binary.is_none() => {
                let Some((op, right)) = display[index + 1..].split_once(' ') else {
                    continue;
                };
                let op = match op {
                    "+" => "Plus",
                    "-" => "Minus",
                    "*" => "Multiply",
                    "/" => "TrueDivide",
                    "//" => "FloorDivide",
                    "%" => "Modulus",
                    "==" => "Eq",
                    "!=" => "NotEq",
                    ">" => "Gt",
                    ">=" => "GtEq",
                    "<" => "Lt",
                    "<=" => "LtEq",
                    _ => continue,
                };
                binary = Some((&display[..index], op, right));
            }
            _ => {}
        }
    }
    binary.filter(|_| nesting == 0)
}

fn displayed_literal_dtype(display: &str) -> &'static str {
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
    if quoted(text).is_some_and(|(_, end)| end == text.len()) {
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
}
