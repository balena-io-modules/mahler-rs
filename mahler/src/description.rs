use std::sync::Arc;

use crate::error::Error;
use crate::runtime::{CallWithContext, Context};

/// A type-erased [`Description`]
pub(crate) type DescribeFn = Arc<dyn Fn(&Context) -> Result<String, Error> + Send + Sync>;

/// Trait for functions that can be used to describe a task
///
/// A description is any function that accepts zero or more context "[extractors](`crate::extract`)" as
/// arguments and returns a String. A context extractor is a type that implements
/// [FromContext](`crate::runtime::FromContext`)
///
/// Supported context extractors are
///
/// - [`crate::extract::Target`] to extract the task target
/// - [`crate::extract::Args`] to extract the task args
/// - [`crate::extract::Path`] to extract the task path
pub trait Description<T>: Clone + Sync + Send + 'static {
    fn call(&self, context: &Context) -> Result<String, Error>;
}

impl<F, T, R> Description<T> for F
where
    F: CallWithContext<T, Output = R>,
    R: Into<String>,
{
    fn call(&self, context: &Context) -> Result<String, Error> {
        self.call_with_context(context).map(Into::into)
    }
}
