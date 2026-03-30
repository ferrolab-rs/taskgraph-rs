use taskgraph::{Task, TaskGraph, DynamicStore};
use std::time::Instant;

fn main() {
    println!("🚀 Starting taskgraph-rs Benchmark...");
    
    benchmark_sync_throughput();
}

fn benchmark_sync_throughput() {
    let count = 1_000_000;
    let mut storage = DynamicStore::new();
    let mut graph = TaskGraph::new(storage);
    
    fn empty_job() -> taskgraph::Result<()> { Ok(()) }
    
    println!("📋 Preparing {} tasks...", count);
    for i in 0..count {
        graph.task(Task::new_static("bench", empty_job), &[]).unwrap();
    }
    
    println!("⚡ Running benchmark (Sync)...");
    let start = Instant::now();
    let res = graph.run_sync();
    let duration = start.elapsed();
    
    match res {
        Ok(()) => {
            let tasks_per_sec = count as f64 / duration.as_secs_f64();
            println!("✅ Completed in {:?}", duration);
            println!("📊 Throughput: {:.2} tasks/sec", tasks_per_sec);
            
            if tasks_per_sec >= 1_000_000.0 {
                println!("🌟 TARGET REACHED: 1M tasks/sec!");
            } else {
                println!("⚠️ Target not quite reached (1M/sec goal).");
            }
        }
        Err(e) => println!("❌ Benchmark failed: {:?}", e),
    }
}
