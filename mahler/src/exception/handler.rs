use crate::error::Error;
use crate::runtime::{CallWith, Channel, Context, System};

/// Trait for functions that can be used to define planning exceptions
///
/// An exception is any function that accepts zero or more "[extractors](`crate::extract`)" as
/// arguments and returns a boolean. An extractor is a type that implements
/// [FromSystem](`crate::runtime::FromSystem`)
pub trait ExceptionHandler<T>: Clone + Sync + Send + 'static {
    fn call(&self, system: &System, context: &Context) -> Result<bool, Error>;
}

impl<F, T, R> ExceptionHandler<T> for F
where
    F: CallWith<T, Output = R>,
    R: Into<bool>,
{
    fn call(&self, system: &System, context: &Context) -> Result<bool, Error> {
        self.call_with(system, context, &Channel::detached())
            .map(Into::into)
    }
}
