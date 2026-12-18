use matchit::Router;
use std::collections::btree_set::Iter;
use std::collections::{BTreeSet, HashMap};

use crate::error::{Error, ErrorKind};
use crate::exception::Exception;
use crate::job::Job;
use crate::json::PathArgs;
use crate::result::Result;
use crate::task::Id as TaskId;

/// A router storing a set of values for each route
#[derive(Debug, Clone)]
struct Routes<T>(Router<BTreeSet<T>>);

impl<T> Default for Routes<T> {
    fn default() -> Self {
        Self(Router::new())
    }
}

impl<T: Ord> Routes<T> {
    /// Add a value to the set for the route
    ///
    /// # Panics
    ///
    /// This function will panic if the route is not valid
    fn insert(&mut self, route: &str, value: T) {
        let mut set = self.0.remove(route).unwrap_or_default();
        set.insert(value);
        self.0.insert(route, set).expect("route should be valid");
    }

    /// Find the values matching the path, along with the route arguments
    fn at(&self, path: &str) -> Option<(PathArgs, Iter<'_, T>)> {
        self.0
            .at(path)
            .ok()
            .map(|matched| (PathArgs::from(matched.params), matched.value.iter()))
    }
}

#[derive(Default, Debug, Clone)]
pub struct Domain {
    jobs: Routes<Job>,
    exceptions: Routes<Exception>,
    // The index stores the reverse relation of task id to a route
    index: HashMap<TaskId, String>,
}

impl Domain {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a job to a domain
    ///
    /// # Panics
    ///
    /// This function will panic if the route is not a valid path
    /// or if a job is assigned to multiple routes
    pub fn job(mut self, route: &'static str, job: Job) -> Self {
        self.insert_job(route, job);
        self
    }

    pub fn insert_job(&mut self, route: &'static str, job: Job) {
        let task_id = job.id();
        self.jobs.insert(route, job);

        // Only allow one assignment of a job to a route
        if let Some(oldroute) = self.index.insert(task_id, String::from(route)) {
            if oldroute != route {
                panic!(
                    "cannot assign '{task_id}' to route '{route}', a previous assignment exists to '{oldroute}'"
                )
            }
        }
    }

    /// Add an exception to the domain
    pub fn exception(mut self, route: &'static str, exception: Exception) -> Self {
        self.exceptions.insert(route, exception);
        self
    }

    pub fn jobs<const N: usize>(self, route: &'static str, list: [Job; N]) -> Self {
        list.into_iter()
            .fold(self, |domain, job| domain.job(route, job))
    }

    /// Find the path that matches the given task id, replacing the route parameters
    /// (`{param}` or `{*param}`) with the values from the provided arguments
    ///
    /// Unused arguments are removed from `args`, and the remaining ones are sorted in the order
    /// they appear in the route. Escaped braces (`{{` and `}}`) are kept as literal braces.
    pub(crate) fn find_path(&self, task_id: TaskId, args: &mut PathArgs) -> Result<String> {
        let route = self.index.get(&task_id).ok_or_else(|| {
            Error::new(
                ErrorKind::UnregisteredJob,
                format!("{task_id} not in domain"),
            )
        })?;

        let mut path = String::with_capacity(route.len());
        let mut used: Vec<&str> = Vec::new();
        let mut missing: Vec<&str> = Vec::new();
        let mut rest = route.as_str();
        while let Some(c) = rest.chars().next() {
            if rest.starts_with("{{") || rest.starts_with("}}") {
                path.push(c);
                rest = &rest[2..];
                continue;
            }

            // a parameter `{name}` or `{*name}`, an unterminated brace is kept as is
            let param = (c == '{').then(|| rest.find('}')).flatten();
            let Some(end) = param else {
                path.push(c);
                rest = &rest[c.len_utf8()..];
                continue;
            };

            let placeholder = &rest[..=end];
            let name = placeholder[1..end].trim_start_matches('*');
            match args.iter().find(|(k, _)| k.as_ref() == name) {
                Some((_, value)) => {
                    path.push_str(value);
                    if !used.contains(&name) {
                        used.push(name);
                    }
                }
                None => missing.push(placeholder),
            }
            rest = &rest[end + 1..];
        }

        if !missing.is_empty() {
            return Err(Error::new(
                ErrorKind::MissingArgs,
                format!(
                    "missing required arguments for job '{task_id}': {}",
                    missing.join(", ")
                ),
            ));
        }

        args.retain(|(k, _)| used.contains(&k.as_ref()));
        args.sort_by_key(|(k, _)| used.iter().position(|u| *u == k.as_ref()));

        Ok(path)
    }

    /// Find a job given the path and the id
    pub fn find_job(&self, path: &str, task_id: TaskId) -> Option<&Job> {
        self.jobs
            .at(path)
            .and_then(|(_, mut jobs)| jobs.find(|job| job.id() == task_id))
    }

    /// Find [`Job`] matches for the given path in the domain
    pub fn find_matching_jobs(&self, path: &str) -> Option<(PathArgs, Iter<'_, Job>)> {
        self.jobs.at(path)
    }

    /// Find [`Exception`] matches for the given path in the domain
    pub fn find_matching_exceptions(&self, path: &str) -> Option<(PathArgs, Iter<'_, Exception>)> {
        self.exceptions.at(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::extract::{Target, View};
    use crate::job::*;
    use crate::json::PathArgs;
    use crate::task::{Handler, Task};

    fn plus_one(mut counter: View<i32>, tgt: Target<i32>) -> View<i32> {
        if *counter < *tgt {
            *counter += 1;
        }

        // Update implements IntoResult
        counter
    }

    fn plus_two(counter: View<i32>, tgt: Target<i32>) -> Vec<Task> {
        if *tgt - *counter < 2 {
            // Returning an empty result tells the planner
            // the task is not applicable to reach the target
            return vec![];
        }

        vec![plus_one.with_target(*tgt), plus_one.with_target(*tgt)]
    }

    #[test]
    #[should_panic]
    fn it_fails_if_assigning_the_same_job_to_multiple_routes() {
        Domain::new()
            .job("/counters/{counter}", update(plus_one))
            .job("/numbers/{counter}", update(plus_one));
    }

    #[test]
    fn it_constructs_a_path_given_arguments() {
        let domain = Domain::new()
            .job("/counters/{counter}", none(plus_one))
            .job("/counters/{counter}", update(plus_two));

        let mut args = PathArgs::from(vec![("counter", "one")]);
        let path = domain.find_path(plus_one.id(), &mut args).unwrap();
        assert_eq!(path, String::from("/counters/one"))
    }

    #[test]
    fn test_wildcard_parameter_replacement() {
        let func = |file: View<()>| file;
        let domain = Domain::new().job("/files/{*path}", update(func));

        let mut args = PathArgs::from(vec![("path", "documents/report.pdf")]);
        let result = domain.find_path(func.id(), &mut args).unwrap();

        assert_eq!(result, "/files/documents/report.pdf".to_string());
    }

    #[test]
    fn test_escaped_parameters_remain() {
        let func = |file: View<()>| file;
        let domain = Domain::new().job("/data/{{counter}}/edit", update(func));

        let mut args = PathArgs::from(vec![("counter", "456")]);
        let result = domain.find_path(func.id(), &mut args).unwrap();

        assert_eq!(result, "/data/{counter}/edit".to_string()); // Escaped `{counter}` remains unchanged
        assert_eq!(args, PathArgs::default()); // counter was never used so it should have been removed
    }

    #[test]
    fn test_mixed_placeholders() {
        let func = |file: View<()>| file;
        let domain = Domain::new().job("/users/{id}/files/{{file}}/{*path}", update(func));

        let mut args = PathArgs::from(vec![
            ("id", "42"),
            ("path", "reports/january.csv"),
            ("unused", "some-value"),
        ]);
        let result = domain.find_path(func.id(), &mut args).unwrap();

        assert_eq!(
            result,
            "/users/42/files/{file}/reports/january.csv".to_string()
        );

        assert_eq!(
            args,
            PathArgs::from(vec![("id", "42"), ("path", "reports/january.csv"),])
        );
    }

    #[test]
    fn test_args_sorted_by_route_order() {
        let func = |file: View<()>| file;
        let domain = Domain::new().job("/users/{id}/files/{*path}", update(func));

        // Args provided in reverse order relative to the route
        let mut args = PathArgs::from(vec![("path", "reports/january.csv"), ("id", "42")]);
        let result = domain.find_path(func.id(), &mut args).unwrap();

        assert_eq!(result, "/users/42/files/reports/january.csv".to_string());

        // Args should be reordered to match route order: id before path
        assert_eq!(
            args,
            PathArgs::from(vec![("id", "42"), ("path", "reports/january.csv")])
        );
    }

    #[test]
    fn test_no_replacement_if_job_not_found() {
        let func = |file: View<()>| file;
        let domain = Domain::new();

        let mut args = PathArgs::from(vec![("counter", "999")]);

        let result = domain.find_path(func.id(), &mut args);
        assert!(result.is_err());
    }

    #[test]
    fn test_error_if_unmatched_placeholders_remain() {
        let func = |file: View<()>| file;
        let domain = Domain::new().job("/tasks/{task_id}/check", update(func));

        let mut args = PathArgs::default(); // No arguments provided
        let result = domain.find_path(func.id(), &mut args);
        assert!(result.is_err());
    }

    // See: https://github.com/ibraheemdev/matchit/issues/75
    #[test]
    fn test_finds_jobs_for_empty_paths() {
        let func = |view: View<()>| view;
        let domain = Domain::new()
            .job("", update(func))
            .job("/other", update(plus_two));

        if let Some((_, mut jobs)) = domain.find_matching_jobs("") {
            assert!(jobs.any(|j| j.id() == func.id()));
        } else {
            panic!("should find a job")
        }
    }
}
