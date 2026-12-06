use std::collections::BTreeMap;

use pyo3::prelude::*;

use super::{attr, dsl_nodes, item, kind, JoinValidation, NodeId, Walker};

impl Walker<'_, '_> {
    pub(super) fn join_validation(&mut self, id: NodeId) -> PyResult<JoinValidation> {
        if self.join_validations.is_none() {
            self.join_validations = Some(self.read_join_validations().unwrap_or_default());
            self.nt.call_method1("set_node", (id,))?;
        }
        Ok(self
            .join_validations
            .as_ref()
            .unwrap()
            .get(&id)
            .copied()
            .unwrap_or_default())
    }

    fn read_join_validations(&self) -> PyResult<BTreeMap<NodeId, JoinValidation>> {
        // Polars 2.1 and 2.2 omit validation from the Join visitor's options.
        // Match outer joins in DSL and IR traversal order, including below source tags.
        let plan = self.serialized_plan()?;
        let mut joins = Vec::new();
        for (kind, node) in dsl_nodes(&plan) {
            if kind == "PipeWithSchema" {
                // The callback can replace or reorder inputs during IR conversion.
                return Ok(BTreeMap::new());
            }
            let args = &node["options"]["args"];
            if let ("Join", Some(how @ ("Left" | "Right"))) = (kind, args["how"].as_str()) {
                let validation = match args["validation"].as_str() {
                    Some("ManyToOne") => JoinValidation::ManyToOne,
                    Some("OneToMany") => JoinValidation::OneToMany,
                    Some("OneToOne") => JoinValidation::OneToOne,
                    _ => JoinValidation::ManyToMany,
                };
                joins.push((how, args["suffix"].as_str(), validation));
            }
        }
        if joins
            .iter()
            .all(|join| join.2 == JoinValidation::ManyToMany)
        {
            return Ok(BTreeMap::new());
        }
        let mut joins = joins.into_iter();
        let mut result = BTreeMap::new();
        let mut pending = vec![self.root];
        while let Some(id) = pending.pop() {
            self.nt.call_method1("set_node", (id,))?;
            if let Ok(node) = self.nt.call_method0("view_current_node") {
                if kind(&node)? == "Join" {
                    let options = node.getattr("options")?;
                    if let Ok(how) = item::<String>(&options, 0) {
                        if matches!(how.as_str(), "Left" | "Right") {
                            let suffix: String = item(&options, 3)?;
                            let Some((dsl_how, dsl_suffix, validation)) = joins.next() else {
                                return Ok(BTreeMap::new());
                            };
                            if dsl_how != how || dsl_suffix != Some(suffix.as_str()) {
                                return Ok(BTreeMap::new());
                            }
                            if result
                                .insert(id, validation)
                                .is_some_and(|prior| prior != validation)
                            {
                                return Ok(BTreeMap::new());
                            }
                        }
                    }
                    // Use explicit left-to-right order for join children.
                    pending.push(attr(&node, "input_right")?);
                    pending.push(attr(&node, "input_left")?);
                    continue;
                }
            }
            let inputs: Vec<NodeId> = self.nt.call_method0("get_inputs")?.extract()?;
            pending.extend(inputs.into_iter().rev());
        }
        if joins.next().is_some() {
            return Ok(BTreeMap::new());
        }
        Ok(result)
    }
}
