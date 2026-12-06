use thiserror::Error;

use crate::ir::{ExprId, NodeId};

/// A reachable plan or expression cannot be evaluated.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum LineageError {
    #[error("plan node {0} is missing")]
    MissingNode(NodeId),
    #[error("expression {0} is missing")]
    MissingExpression(ExprId),
    #[error("cycle at plan node {0}")]
    PlanCycle(NodeId),
    #[error("cycle at expression {0}")]
    ExpressionCycle(ExprId),
    #[error("column {column:?} is unavailable at plan node {node}")]
    MissingColumn { node: NodeId, column: String },
    #[error("column {column:?} is ambiguous at plan node {node}")]
    AmbiguousColumn { node: NodeId, column: String },
    #[error("invalid plan node {node}: {reason}")]
    InvalidNode { node: NodeId, reason: &'static str },
}
