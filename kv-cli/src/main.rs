//! Command-line interface for the key-value store

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "kv-cli")]
#[command(about = "A CLI for interacting with the distributed key-value store")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Get a value by key
    Get {
        #[arg(short, long)]
        key: String,
    },
    /// Set a key-value pair
    Set {
        #[arg(short, long)]
        key: String,
        #[arg(short, long)]
        value: String,
    },
    /// Delete a key
    Delete {
        #[arg(short, long)]
        key: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _cli = Cli::parse();

    println!("KV-CLI - Coming soon!");
    println!("This CLI will be implemented after the core Raft algorithm is complete.");

    Ok(())
}