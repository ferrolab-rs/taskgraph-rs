//! CLI for taskgraph-rs.
//! Allows running DAGs from the command line.

use clap::Parser;
use taskgraph::{Task, TaskGraph, StaticStore};
use colored::*;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Name of the task to run (demo mode).
    #[arg(short, long, default_value = "demo")]
    name: String,
}

fn job_a() -> taskgraph::Result<()> {
    println!("{} Executing Task A...", "➔".blue());
    Ok(())
}

fn job_b() -> taskgraph::Result<()> {
    println!("{} Executing Task B...", "➔".green());
    Ok(())
}

fn main() -> taskgraph::Result<()> {
    let args = Args::parse();
    println!("{} Starting taskgraph-rs CLI v{}", "🚀".bold(), env!("CARGO_PKG_VERSION"));
    
    if args.name == "demo" {
        println!("{} Running demo DAG: A -> B", "📋".yellow());
        
        let storage = StaticStore::<10>::new()?;
        let mut graph = TaskGraph::new(storage);
        
        let id_a = graph.task(Task::new_static("TaskA", job_a), &[])?;
        let _id_b = graph.task(Task::new_static("TaskB", job_b), &[id_a])?;
        
        graph.run_sync()?;
        println!("{} Demo finished successfully!", "✅".bold().green());
    }

    Ok(())
}
