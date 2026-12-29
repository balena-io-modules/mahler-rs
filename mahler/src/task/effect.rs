use futures::future::{self, BoxFuture, FutureExt};
use std::convert::Infallible;
use std::future::Future;

/// Whether an effect is being simulated or executed
enum Mode {
    Pure,
    Run,
}

/// A deferred computation, the effectful part only runs in [`Mode::Run`]
///
/// In [`Mode::Pure`] the returned future is always ready.
type Thunk<O, E> = Box<dyn FnOnce(Mode) -> BoxFuture<'static, Result<O, E>> + Send>;

/// Encode pure and IO operations on a single type
///
/// An `Effect` is a way to define an effectful operation on a system, but to also provide a
/// way to simulate/test the changes the operation will have on the system (the `pure` part of the
/// effect).
///
/// `Effect` is used as a return type for the Job handler to allow the planner to safely test the
/// Job effect without actually having to run the function.
///
/// An effect may be pure, meaning it has no side-effects (is just a value), or IO, meaning it
/// has pure and effectful computations.
pub struct Effect<O, E = Infallible>(Inner<O, E>);

enum Inner<O, E> {
    /// Pure computation with no side-effects
    Pure(Result<O, E>),
    /// Effectful computation
    IO(Thunk<O, E>),
}

impl<O: Send + 'static, E: Send + 'static> Effect<O, E> {
    /// Create a pure `Effect`
    pub fn of(o: O) -> Self {
        Self::from_result(Ok(o))
    }

    /// Create a pure effect from an `Error`
    pub(crate) fn from_error(e: E) -> Self {
        Self::from_result(Err(e))
    }

    /// Create a pure effect from a `Result`
    pub(crate) fn from_result(res: Result<O, E>) -> Self {
        Effect(Inner::Pure(res))
    }

    /// Convert the effect to an effectful computation
    ///
    /// The function receives the output of the pure computation, and it is only called
    /// when the effect is [run](Effect::run).
    pub fn with_io<F, Res>(self, f: F) -> Effect<O, E>
    where
        F: FnOnce(O) -> Res + Send + 'static,
        Res: Future<Output = Result<O, E>> + Send + 'static,
    {
        let input = self.pure();
        Effect(Inner::IO(Box::new(move |mode| match (mode, input) {
            (Mode::Run, Ok(o)) => f(o).boxed(),
            (_, input) => future::ready(input).boxed(),
        })))
    }

    /// Apply `f` to the result of the effect, in both its pure and effectful parts
    fn then<O1, E1, F>(self, f: F) -> Effect<O1, E1>
    where
        O1: Send + 'static,
        E1: Send + 'static,
        F: FnOnce(Result<O, E>) -> Result<O1, E1> + Send + 'static,
    {
        match self.0 {
            Inner::Pure(output) => Effect::from_result(f(output)),
            Inner::IO(thunk) => Effect(Inner::IO(Box::new(move |mode| thunk(mode).map(f).boxed()))),
        }
    }

    /// Transform the effect output type using a pure function
    pub fn map<O1, F>(self, f: F) -> Effect<O1, E>
    where
        O1: Send + 'static,
        F: FnOnce(O) -> O1 + Send + 'static,
    {
        self.then(|res| res.map(f))
    }

    /// Transform the effect output type using a pure function returning a Result
    pub fn and_then<O1, F>(self, f: F) -> Effect<O1, E>
    where
        O1: Send + 'static,
        F: FnOnce(O) -> Result<O1, E> + Send + 'static,
    {
        self.then(|res| res.and_then(f))
    }

    /// Transform the error type of the Effect
    pub fn map_err<E1, F>(self, f: F) -> Effect<O, E1>
    where
        E1: Send + 'static,
        F: FnOnce(E) -> E1 + Send + 'static,
    {
        self.then(|res| res.map_err(f))
    }

    /// Run the *pure* part of the Effect
    pub fn pure(self) -> Result<O, E> {
        match self.0 {
            Inner::Pure(output) => output,
            Inner::IO(thunk) => thunk(Mode::Pure)
                .now_or_never()
                .expect("the pure part of an effect should complete immediately"),
        }
    }

    /// Run the effectful (IO) part of the effect
    pub async fn run(self) -> Result<O, E> {
        match self.0 {
            Inner::Pure(output) => output,
            Inner::IO(thunk) => thunk(Mode::Run).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{sleep, Duration};

    #[test]
    fn it_allows_wrapping_a_value() {
        let effect: Effect<i32> = Effect::of(0);
        assert_eq!(effect.pure(), Ok(0))
    }

    #[tokio::test]
    async fn it_allows_async_executions() {
        let effect = Effect::of(0)
            .map(|x| x + 1)
            .with_io(|x| async move {
                sleep(Duration::from_millis(10)).await;
                Ok(x + 1) as Result<i32, ()>
            })
            .map(|x| format!("result: {x}"));

        assert_eq!(effect.run().await, Ok("result: 2".to_string()))
    }

    #[test]
    fn it_allows_sync_executions() {
        let effect = Effect::of(0)
            .map(|x| x + 1)
            .with_io(|x| async move {
                sleep(Duration::from_millis(10)).await;
                Ok(x + 1) as Result<i32, ()>
            })
            .map(|x| format!("result: {x}"));

        assert_eq!(effect.pure(), Ok("result: 1".to_string()))
    }

    #[test]
    fn it_allows_errors_in_sync_executions() {
        let effect = Effect::from_error("ERROR").with_io(|x| async move {
            sleep(Duration::from_millis(10)).await;
            Ok(x + 1) as Result<i32, &str>
        });

        assert_eq!(effect.pure(), Err("ERROR"))
    }

    #[tokio::test]
    async fn it_propagates_errors_in_async_calls() {
        let effect = Effect::of(0).with_io(|_| async move {
            sleep(Duration::from_millis(10)).await;
            Err("this is an error")
        });

        assert_eq!(effect.run().await, Err("this is an error"))
    }
}
