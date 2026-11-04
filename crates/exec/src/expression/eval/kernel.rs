use common::Result;
use common::protocol::{ExprKind, PhysicalExpr};
use functions::FunctionRegistry;

use crate::expression::value::ExpressionValue;
use crate::pipeline::DataChunkView;

/// Identifies a node in the core typed-expression protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExpressionNodeKind {
    /// A reference to an input column.
    Column,
    /// A constant value.
    Literal,
    /// A binary operation.
    Binary,
    /// A cast operation.
    Cast,
    /// A unary operation.
    Unary,
    /// An `IN` or `NOT IN` expression.
    InList,
    /// A `LIKE` or `NOT LIKE` expression.
    Like,
    /// A conditional expression.
    Case,
    /// A registered scalar function call.
    Call,
}

impl ExpressionNodeKind {
    pub(super) fn of(expression: &PhysicalExpr) -> Self {
        match &expression.kind {
            ExprKind::Column { .. } => Self::Column,
            ExprKind::Literal(_) => Self::Literal,
            ExprKind::Binary { .. } => Self::Binary,
            ExprKind::Cast { .. } => Self::Cast,
            ExprKind::Unary { .. } => Self::Unary,
            ExprKind::InList { .. } => Self::InList,
            ExprKind::Like { .. } => Self::Like,
            ExprKind::Case { .. } => Self::Case,
            ExprKind::Call { .. } => Self::Call,
        }
    }
}

/// Services available to a kernel while evaluating one expression tree.
pub trait ExpressionEvaluationContext {
    /// Returns the active input view.
    fn input(&self) -> &std::sync::Arc<DataChunkView>;
    /// Returns the shared registry used to dispatch registered scalar functions.
    fn functions(&self) -> &FunctionRegistry;
    /// Recursively evaluates a child expression with the same providers.
    fn evaluate(&self, expression: &PhysicalExpr) -> Result<ExpressionValue>;
}

/// Evaluates one category of typed expression node.
pub trait ExpressionKernel: Send + Sync {
    /// Explicitly permits the standard typed scan-predicate semantics for this node.
    fn supports_scan_preparation(&self) -> bool { false }
    /// Opts into input-independent preparation. Errors remain lazy at evaluation.
    fn prepare_constant(&self, _: &PhysicalExpr) -> Option<Result<ExpressionValue>> { None }
    /// Returns the node category handled by this kernel.
    fn kind(&self) -> ExpressionNodeKind;
    /// Evaluates the node using shared recursive evaluation services.
    fn evaluate(
        &self,
        expression: &PhysicalExpr,
        context: &dyn ExpressionEvaluationContext,
    ) -> Result<ExpressionValue>;
}

/// Resolves expression nodes to their registered kernel implementations.
pub trait ExpressionKernelProvider: Send + Sync {
    /// Returns the kernel for a node category, if the provider supports it.
    fn kernel(&self, kind: ExpressionNodeKind) -> Option<&dyn ExpressionKernel>;
}

/// Adapts a function to the [`ExpressionKernel`] interface.
pub struct ExpressionKernelFn<F> {
    kind: ExpressionNodeKind,
    evaluate: F,
    prepare: Option<fn(&PhysicalExpr) -> Result<ExpressionValue>>,
    scan_preparation: bool,
}

impl<F> ExpressionKernelFn<F> {
    /// Creates a kernel adapter for one typed node category.
    pub fn new(kind: ExpressionNodeKind, evaluate: F) -> Self {
        Self { kind, evaluate, prepare: None, scan_preparation: false }
    }

    /// Enables constant preparation only for kernels with input-independent semantics.
    pub fn with_constant_preparation(mut self, prepare: fn(&PhysicalExpr) -> Result<ExpressionValue>) -> Self {
        self.prepare = Some(prepare);
        self
    }

    /// Opts into the standard comparison/Boolean scan-predicate compiler.
    pub fn with_scan_preparation(mut self) -> Self {
        self.scan_preparation = true;
        self
    }
}

impl<F> ExpressionKernel for ExpressionKernelFn<F>
where
    F: Fn(&PhysicalExpr, &dyn ExpressionEvaluationContext) -> Result<ExpressionValue>
    + Send
    + Sync,
{
    fn kind(&self) -> ExpressionNodeKind {
        self.kind
    }

    fn prepare_constant(&self, expression: &PhysicalExpr) -> Option<Result<ExpressionValue>> {
        self.prepare.map(|prepare| prepare(expression))
    }

    fn supports_scan_preparation(&self) -> bool { self.scan_preparation }

    fn evaluate(
        &self,
        expression: &PhysicalExpr,
        context: &dyn ExpressionEvaluationContext,
    ) -> Result<ExpressionValue> {
        (self.evaluate)(expression, context)
    }
}
