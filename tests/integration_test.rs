use taskgraph::{Task, TaskError};

#[test]
fn test_dag_execution() {
    let storage = taskgraph::StaticStore::<10>::new().unwrap();
    let mut graph = taskgraph::TaskGraph::new(storage);
    
    // Atomic shared state for thread-safe testing
    use core::sync::atomic::{AtomicI32, Ordering};
    static RUN_COUNT: AtomicI32 = AtomicI32::new(0);

    fn job_a() -> taskgraph::Result<()> { RUN_COUNT.fetch_add(1, Ordering::SeqCst); Ok(()) }
    fn job_b() -> taskgraph::Result<()> { RUN_COUNT.fetch_add(1, Ordering::SeqCst); Ok(()) }

    let t1 = Task::new_static("A", job_a);
    let t2 = Task::new_static("B", job_b);

    let id1 = graph.task(t1, &[]).unwrap();
    let _id2 = graph.task(t2, &[id1]).unwrap();

    assert!(graph.run_sync().is_ok());
    assert_eq!(RUN_COUNT.load(Ordering::SeqCst), 2);
}

#[test]
fn test_cycle_error() {
    use taskgraph::{TaskStore, TaskStatus, validate_graph};
    use core::sync::atomic::{AtomicUsize};

    struct CycleStore {
        task: taskgraph::Task,
    }
    impl TaskStore for CycleStore {
        fn add_task(&mut self, _: taskgraph::Task, _: &[usize]) -> taskgraph::Result<usize> { Ok(0) }
        fn get_successors(&self, _: usize) -> u64 { 1 } // Successor is itself (Cycle!)
        fn get_task(&self, _: usize) -> Option<&taskgraph::Task> { Some(&self.task) }
        fn get_task_mut(&mut self, _: usize) -> Option<&mut taskgraph::Task> { Some(&mut self.task) }
        fn update_status(&mut self, _: usize, s: TaskStatus) -> taskgraph::Result<()> { self.task.status = s; Ok(()) }
        fn task_count(&self) -> usize { 1 }
    }

    fn dummy() -> taskgraph::Result<()> { Ok(()) }
    let mut task = taskgraph::Task::new_static("SelfCycle", dummy);
    task.remaining_deps = AtomicUsize::new(1); // Depends on itself
    task.initial_deps = 1;

    let mut store = CycleStore { task };
    let res = validate_graph(&mut store);
    assert_eq!(res, Err(TaskError::CycleDetected));
}

#[tokio::test]
#[cfg(feature = "async")]
async fn test_async_dag() {
    let storage = taskgraph::DynamicStore::new();
    let mut graph = taskgraph::TaskGraph::new(storage);
    
    fn job_a() -> taskgraph::Result<()> { Ok(()) }
    fn job_b() -> taskgraph::Result<()> { Ok(()) }

    let id1 = graph.task(Task::new_static("A", job_a), &[]).unwrap();
    let _id2 = graph.task(Task::new_static("B", job_b), &[id1]).unwrap();

    assert!(graph.run_async().await.is_ok());
}

#[test]
fn test_empty_dag() {
    let storage = taskgraph::StaticStore::<10>::new().unwrap();
    let mut graph = taskgraph::TaskGraph::new(storage);
    assert!(graph.run_sync().is_ok());
}

#[test]
#[cfg(feature = "std")]
fn test_task_panic() {
    let storage = taskgraph::StaticStore::<10>::new().unwrap();
    let mut graph = taskgraph::TaskGraph::new(storage);
    
    // This job will panic
    fn job_panic() -> taskgraph::Result<()> { panic!("BOOM"); }
    fn job_normal() -> taskgraph::Result<()> { Ok(()) }

    let id1 = graph.task(Task::new_static("PanicMan", job_panic), &[]).unwrap();
    let _id2 = graph.task(Task::new_static("Follower", job_normal), &[id1]).unwrap();

    let res = graph.run_sync();
    // In sync mode, catch_unwind returns an error
    assert!(res.is_err());
}

#[tokio::test]
#[cfg(feature = "async")]
async fn test_timeout_cancellation() {
    let storage = taskgraph::DynamicStore::new();
    let mut graph = taskgraph::TaskGraph::new(storage);
    
    // Long job
    let long_job = || {
        let fut = async {
            tokio::time::sleep(core::time::Duration::from_millis(500)).await;
            Ok(())
        };
        Box::pin(fut) as core::pin::Pin<Box<dyn core::future::Future<Output = taskgraph::Result<()>> + Send>>
    };

    let mut t = Task::new_async("SlowTask", long_job);
    t.timeout = Some(core::time::Duration::from_millis(50)); // Timeout faster than job
    
    graph.task(t, &[]).unwrap();
    
    // run_async should NOT wait 500ms
    let start = std::time::Instant::now();
    let res = graph.run_async().await;
    assert!(start.elapsed() < core::time::Duration::from_millis(150));
    assert!(res.is_err());
}

#[tokio::test]
#[cfg(feature = "async")]
async fn test_stress_64_tasks() {
    let storage = taskgraph::DynamicStore::new();
    let mut graph = taskgraph::TaskGraph::new(storage);
    
    fn dummy() -> taskgraph::Result<()> { Ok(()) }
    
    // Linear chain of 64 tasks (max supported by bitmask MVP)
    let mut prev = None;
    for _ in 0..64 {
        let deps = if let Some(p) = prev { vec![p] } else { vec![] };
        let id = graph.task(Task::new_static("node", dummy), &deps).unwrap();
        prev = Some(id);
    }
    
    assert!(graph.run_async().await.is_ok());
}
