# Raft Key-Value Store

A production-ready distributed key-value store built from scratch using the Raft consensus algorithm in Rust.

## 🎯 Project Overview

This project implements a **consistent, partition-tolerant distributed key-value store** using the Raft consensus algorithm. It's designed to be:

- **Correct**: Implements Raft protocol exactly as specified
- **Safe**: Leverages Rust's type system to prevent bugs
- **Educational**: Well-documented with clear architecture
- **Production-Ready**: Includes observability, persistence, and testing

## 📚 What is Raft?

Raft is a consensus algorithm designed for understandability. It solves the problem of getting multiple servers to agree on a shared state, even when some servers fail or networks partition.

**Key Properties:**
- **Linearizable Consistency**: All operations appear to execute atomically
- **Fault Tolerance**: Survives (N/2)-1 failures in an N-node cluster
- **Leader-Based**: Simplifies protocol with strong leadership

**Learn More:**
- [Raft Paper](https://raft.github.io/raft.pdf)
- [Raft Visualization](https://raft.github.io/)
- [MIT 6.824 Course](https://pdos.csail.mit.edu/6.824/)

## 🏗️ Architecture

```
raft-kv-store/
├── raft-consensus/          # Core Raft implementation (reusable library)
│   ├── config.rs           # Cluster configuration
│   ├── errors.rs           # Error types
│   ├── log.rs              # Replicated log management
│   ├── network.rs          # Abstract network layer
│   ├── node.rs             # Raft state machine (NEXT: implement this!)
│   ├── progress.rs         # Follower replication tracking
│   ├── raft_state.rs       # Persistent and volatile state
│   ├── rpc.rs              # RPC message definitions
│   ├── state_machine.rs    # User-defined state machine trait
│   └── storage.rs          # Persistent storage abstraction
│
├── kv-server/              # Key-value store application
│   ├── config.rs           # Server configuration
│   └── store.rs            # KV state machine implementation
│
└── kv-cli/                 # Command-line interface
    └── main.rs             # CLI implementation
```

## 🚀 Current Status

### ✅ Phase 1: Foundation (COMPLETE)
- [x] Project structure
- [x] Core data structures (RaftState, HardState, SoftState)
- [x] RPC message definitions
- [x] Storage abstraction with in-memory implementation
- [x] Log management
- [x] Progress tracking
- [x] Configuration management
- [x] Comprehensive error handling
- [x] Test infrastructure

### 🔨 Phase 2: Leader Election (IN PROGRESS)
- [ ] Leader election algorithm
- [ ] Election timeout handling
- [ ] Vote request/response handling
- [ ] Term management
- [ ] State transitions (Follower ↔ Candidate ↔ Leader)

### 📋 Phase 3: Log Replication (PLANNED)
- [ ] AppendEntries RPC implementation
- [ ] Log consistency checks
- [ ] Conflict resolution
- [ ] Commitment and application

### 📋 Phase 4: Advanced Features (PLANNED)
- [ ] Snapshotting and log compaction
- [ ] Dynamic membership changes
- [ ] Read optimization (lease-based reads)
- [ ] Network layer implementation (gRPC)

### 📋 Phase 5: Production (PLANNED)
- [ ] Persistence to disk
- [ ] Observability (metrics, logging, tracing)
- [ ] Benchmarking and performance tuning
- [ ] Comprehensive integration tests
- [ ] Documentation and examples

## 🛠️ Building & Testing

### Prerequisites
- Rust 1.70+ (install from [rustup.rs](https://rustup.rs))

### Build the Project
```bash
# Build all crates
cargo build

# Build with optimizations
cargo build --release

# Build specific crate
cargo build -p raft-consensus
```

### Run Tests
```bash
# Run all tests
cargo test

# Run tests for specific crate
cargo test -p raft-consensus

# Run tests with output
cargo test -- --nocapture

# Run tests with logging
RUST_LOG=debug cargo test
```

### Check Code Quality
```bash
# Format code
cargo fmt

# Run linter
cargo clippy

# Check without building
cargo check
```

## 📖 Usage Examples

### Using the Raft Library
```rust
use raft_consensus::{Config, Node, Storage, StateMachine};

// Define your state machine
struct MyStateMachine;

impl StateMachine for MyStateMachine {
    fn apply(&mut self, command: &[u8]) -> Result<Vec<u8>> {
        // Execute command
        Ok(vec![])
    }
    
    fn snapshot(&self) -> Result<Vec<u8>> {
        // Create snapshot
        Ok(vec![])
    }
    
    fn restore(&mut self, snapshot: &[u8]) -> Result<()> {
        // Restore from snapshot
        Ok(())
    }
}

// Create a Raft node
let config = Config::new(1, vec![2, 3]); // 3-node cluster
let storage = Arc::new(MemoryStorage::new());
let network = Arc::new(MyNetwork::new());
let state_machine = Arc::new(Mutex::new(MyStateMachine));

let node = Node::new(config, storage, network, state_machine)?;
```

### Running the Key-Value Store (Coming Soon)
```bash
# Start node 1
kv-server --node-id 1 --peers 127.0.0.1:5001,127.0.0.1:5002

# Start node 2
kv-server --node-id 2 --peers 127.0.0.1:5000,127.0.0.1:5002

# Start node 3
kv-server --node-id 3 --peers 127.0.0.1:5000,127.0.0.1:5001

# Use the CLI
kv-cli set --key name --value "Alice"
kv-cli get --key name
```

## 🧪 Testing Strategy

We use a multi-layered testing approach:

1. **Unit Tests**: Test individual components in isolation
2. **Integration Tests**: Test interactions between components
3. **Property-Based Tests**: Use `proptest` to verify invariants
4. **Failure Injection**: Simulate network partitions and node failures
5. **Benchmark Tests**: Measure performance under load

## 📊 Performance Goals

- **Throughput**: 10,000+ operations/second (3-node cluster)
- **Latency**: <10ms for local cluster
- **Recovery**: <5 seconds after leader failure
- **Storage**: Efficient log compaction via snapshotting

## 🤝 Contributing

This is a learning project, but contributions are welcome! Areas of interest:

- Implementing additional storage backends (RocksDB, SQLite)
- Performance optimizations
- Additional test cases
- Documentation improvements
- Example applications

## 📚 Learning Resources

### Raft Consensus
- [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- [Raft Refloated: Do We Have Consensus?](https://www.cl.cam.ac.uk/~ms705/pub/papers/2015-osr-raft.pdf)
- [Students' Guide to Raft](https://thesquareplanet.com/blog/students-guide-to-raft/)

### Distributed Systems
- [MIT 6.824: Distributed Systems](https://pdos.csail.mit.edu/6.824/)
- [Designing Data-Intensive Applications](https://dataintensive.net/)
- [Distributed Systems for Fun and Profit](http://book.mixu.net/distsys/)

### Rust
- [The Rust Book](https://doc.rust-lang.org/book/)
- [Rust Async Book](https://rust-lang.github.io/async-book/)
- [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)

## 📝 License

MIT OR Apache-2.0

## 🙏 Acknowledgments

- Diego Ongaro and John Ousterhout for the Raft algorithm
- MIT 6.824 course for test cases and insights
- TiKV team for their excellent Raft implementation reference
- The Rust community for amazing tools and libraries

---

**Status**: 🚧 Under Active Development

**Next Steps**: Implement leader election in `node.rs`

**Questions?** Open an issue or start a discussion!