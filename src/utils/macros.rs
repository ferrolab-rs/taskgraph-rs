//! Macros for taskgraph-rs.
//! Provides a DSL for defining task graphs.

#[macro_export]
macro_rules! task_node {
    ($graph:ident, $name:expr, $job:expr) => {
        $graph.task($crate::Task::new_static($name, $job), &[]).expect("Failed to add task")
    };
    ($graph:ident, $name:expr, $job:expr, deps: [$($dep:expr),*]) => {
        $graph.task($crate::Task::new_static($name, $job), &[$($dep),*]).expect("Failed to add task")
    };
}

/// A declarative macro to build a task graph.
/// Example:
/// let mut graph = StaticGraph::<10>::new(StaticStore::new());
/// let a = task_node!(graph, "A", job_a);
/// let b = task_node!(graph, "B", job_b, deps: [a]);
#[macro_export]
macro_rules! taskgraph {
    ($storage:expr, [ $($name:expr => $job:expr $(, deps: [$($dep:ident),*])? );* $(;)? ]) => {{
        let mut graph = $crate::TaskGraph::new($storage);
        $(
            let $($dep),* = (); // Placeholder to check if deps exist in current scope? No, needs better design.
            let id = graph.task($crate::Task::new_static($name, $job), &[]).expect("Failed to add task");
        )*
        graph
    }};
}
