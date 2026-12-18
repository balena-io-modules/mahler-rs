use super::channel::Channel;
use super::context::Context;
use super::from_context::FromContext;
use super::from_system::FromSystem;
use super::system::System;

use crate::result::Result;

/// A function whose arguments can all be extracted from the system
///
/// This is implemented for every function of up to 16 [`FromSystem`] arguments, and it is used
/// to implement the user facing handler traits.
pub trait CallWith<Args>: Clone + Send + Sync + 'static {
    /// The function return type
    type Output;

    /// Extract the arguments and call the function
    fn call_with(
        &self,
        system: &System,
        context: &Context,
        channel: &Channel,
    ) -> Result<Self::Output>;

    /// Return true if every argument is scoped to the task path
    fn is_scoped() -> bool;
}

/// A function whose arguments can all be extracted from the task context
///
/// This is implemented for every function of up to 16 [`FromContext`] arguments.
pub trait CallWithContext<Args>: Clone + Send + Sync + 'static {
    /// The function return type
    type Output;

    /// Extract the arguments and call the function
    fn call_with_context(&self, context: &Context) -> Result<Self::Output>;
}

macro_rules! impl_call_with {
    ($($ty:ident),*) => {
        #[allow(non_snake_case, unused_variables)]
        impl<F, R, $($ty,)*> CallWith<($($ty,)*)> for F
        where
            F: Fn($($ty,)*) -> R + Clone + Send + Sync + 'static,
            $($ty: FromSystem,)*
        {
            type Output = R;

            fn call_with(&self, system: &System, context: &Context, channel: &Channel) -> Result<R> {
                $(let $ty = $ty::from_system(system, context, channel)?;)*
                Ok(self($($ty,)*))
            }

            fn is_scoped() -> bool {
                true $(&& $ty::is_scoped())*
            }
        }

        #[allow(non_snake_case, unused_variables)]
        impl<F, R, $($ty,)*> CallWithContext<($($ty,)*)> for F
        where
            F: Fn($($ty,)*) -> R + Clone + Send + Sync + 'static,
            $($ty: FromContext,)*
        {
            type Output = R;

            fn call_with_context(&self, context: &Context) -> Result<R> {
                $(let $ty = $ty::from_context(context)?;)*
                Ok(self($($ty,)*))
            }
        }
    };
}

impl_call_with!();
impl_call_with!(T1);
impl_call_with!(T1, T2);
impl_call_with!(T1, T2, T3);
impl_call_with!(T1, T2, T3, T4);
impl_call_with!(T1, T2, T3, T4, T5);
impl_call_with!(T1, T2, T3, T4, T5, T6);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15);
impl_call_with!(T1, T2, T3, T4, T5, T6, T7, T8, T9, T10, T11, T12, T13, T14, T15, T16);
