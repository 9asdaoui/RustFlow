# RustFlow Module Structure & Organization

## Module Hierarchy

This document defines the detailed module structure for RustFlow, specifying the responsibilities of each module and their relationships.

```
rustflow/
├── src/
│   ├── lib.rs                 # Public API exports and documentation
│   ├── prelude.rs            # Common imports for users
│   │
│   ├── core/                 # Core abstractions and traits
│   │   ├── mod.rs           
│   │   ├── event.rs         # Event<T> and EventMetadata
│   │   ├── stream.rs        # Stream<T> builder and pipeline
│   │   ├── traits.rs        # Source, Operator, Sink traits
│   │   └── config.rs        # Configuration structures
│   │
│   ├── engine/              # Execution engine
│   │   ├── mod.rs
│   │   ├── executor.rs      # Task execution and coordination
│   │   ├── scheduler.rs     # Event scheduling and timing
│   │   ├── buffer.rs        # Internal buffering mechanisms
│   │   ├── pipeline.rs      # Pipeline orchestration
│   │   └── runtime.rs       # Runtime lifecycle management
│   │
│   ├── operators/           # Stream transformation operators
│   │   ├── mod.rs
│   │   ├── stateless/       # Stateless transformations
│   │   │   ├── mod.rs
│   │   │   ├── map.rs       # Map operator
│   │   │   ├── filter.rs    # Filter operator
│   │   │   ├── flat_map.rs  # FlatMap operator
│   │   │   └── inspect.rs   # Side-effect operator
│   │   ├── stateful/        # Stateful operations
│   │   │   ├── mod.rs
│   │   │   ├── reduce.rs    # Reduce operator
│   │   │   ├── scan.rs      # Scan operator
│   │   │   ├── group_by.rs  # GroupBy operator
│   │   │   └── aggregate.rs # Aggregation operators
│   │   └── window/          # Windowing operations
│   │       ├── mod.rs
│   │       ├── tumbling.rs  # Tumbling windows
│   │       ├── sliding.rs   # Sliding windows
│   │       ├── session.rs   # Session windows
│   │       └── watermark.rs # Watermark handling
│   │
│   ├── connectors/          # Data source connectors
│   │   ├── mod.rs
│   │   ├── traits.rs        # Source trait implementations
│   │   ├── file/            # File-based sources
│   │   │   ├── mod.rs
│   │   │   ├── reader.rs    # File reading logic
│   │   │   ├── watcher.rs   # File change detection
│   │   │   └── rotation.rs  # Log rotation handling
│   │   ├── network/         # Network sources
│   │   │   ├── mod.rs
│   │   │   ├── tcp.rs       # TCP socket sources
│   │   │   ├── udp.rs       # UDP socket sources
│   │   │   ├── http.rs      # HTTP client sources
│   │   │   └── websocket.rs # WebSocket sources
│   │   ├── messaging/       # Message queue sources
│   │   │   ├── mod.rs
│   │   │   ├── kafka.rs     # Apache Kafka
│   │   │   ├── rabbitmq.rs  # RabbitMQ
│   │   │   └── redis.rs     # Redis Streams
│   │   └── generators/      # Synthetic data sources
│   │       ├── mod.rs
│   │       ├── sequence.rs  # Sequential generators
│   │       ├── random.rs    # Random data generators
│   │       └── timer.rs     # Time-based generators
│   │
│   ├── sinks/               # Data output sinks
│   │   ├── mod.rs
│   │   ├── traits.rs        # Sink trait implementations
│   │   ├── io/              # I/O based sinks
│   │   │   ├── mod.rs
│   │   │   ├── console.rs   # Console output
│   │   │   ├── file.rs      # File output
│   │   │   └── network.rs   # Network output
│   │   ├── database/        # Database sinks
│   │   │   ├── mod.rs
│   │   │   ├── postgres.rs  # PostgreSQL
│   │   │   ├── mysql.rs     # MySQL
│   │   │   └── sqlite.rs    # SQLite
│   │   ├── messaging/       # Message queue sinks
│   │   │   ├── mod.rs
│   │   │   ├── kafka.rs     # Kafka producer
│   │   │   └── redis.rs     # Redis publisher
│   │   └── custom/          # Custom sink implementations
│   │       ├── mod.rs
│   │       ├── callback.rs  # Function callback sink
│   │       └── batch.rs     # Batching sink wrapper
│   │
│   ├── state/               # State management
│   │   ├── mod.rs
│   │   ├── manager.rs       # State manager trait and impls
│   │   ├── memory.rs        # In-memory state backend
│   │   ├── persistent.rs    # Persistent state backends
│   │   └── distributed.rs   # Distributed state (future)
│   │
│   ├── buffer/              # Buffering mechanisms
│   │   ├── mod.rs
│   │   ├── ring.rs          # Ring buffer implementation
│   │   ├── bounded.rs       # Bounded queue
│   │   ├── spill.rs         # Disk spill buffers
│   │   └── adaptive.rs      # Adaptive sizing
│   │
│   ├── backpressure/        # Flow control
│   │   ├── mod.rs
│   │   ├── strategies.rs    # Backpressure strategies
│   │   ├── monitor.rs       # Pressure monitoring
│   │   └── controller.rs    # Flow controller
│   │
│   ├── metrics/             # Observability
│   │   ├── mod.rs
│   │   ├── collector.rs     # Metrics collection
│   │   ├── reporter.rs      # Metrics reporting
│   │   ├── prometheus.rs    # Prometheus integration
│   │   └── types.rs         # Metric type definitions
│   │
│   ├── error/               # Error handling
│   │   ├── mod.rs
│   │   ├── types.rs         # Error type definitions
│   │   ├── handlers.rs      # Error handler implementations
│   │   ├── recovery.rs      # Recovery strategies
│   │   └── reporting.rs     # Error reporting
│   │
│   └── utils/               # Utility modules
│       ├── mod.rs
│       ├── time.rs          # Time utilities
│       ├── sync.rs          # Synchronization primitives
│       ├── codec.rs         # Serialization/deserialization
│       └── testing.rs       # Testing utilities
│
├── examples/                # Usage examples
│   ├── basic_pipeline.rs
│   ├── file_processing.rs
│   ├── real_time_analytics.rs
│   ├── windowed_aggregation.rs
│   └── custom_operators.rs
│
├── tests/                   # Integration tests
│   ├── integration/
│   │   ├── pipeline_tests.rs
│   │   ├── operator_tests.rs
│   │   └── connector_tests.rs
│   └── benchmarks/
│       ├── throughput.rs
│       ├── latency.rs
│       └── memory.rs
│
└── benches/                 # Performance benchmarks
    ├── pipeline_bench.rs
    ├── operator_bench.rs
    └── memory_bench.rs
```

## Module Responsibilities

### Core Modules

#### `src/core/`
**Purpose**: Fundamental abstractions and types
- `event.rs`: Event wrapper and metadata
- `stream.rs`: Main Stream<T> builder API  
- `traits.rs`: Core trait definitions
- `config.rs`: Configuration structures

**Documentation**: Each module includes comprehensive doc comments:
```rust
/// Core event abstraction for RustFlow streaming
/// 
/// # Example
/// ```rust
/// use rustflow::core::Event;
/// let event = Event::new("data", "source1");
/// ```
pub struct Event<T> { ... }
```

**Dependencies**: None (foundation layer)

#### `src/engine/`
**Purpose**: Runtime execution and coordination
- `executor.rs`: Async task execution using Tokio runtime with work-stealing scheduler
- `scheduler.rs`: Event timing and scheduling with configurable batching
- `buffer.rs`: Lock-free ring buffers and adaptive sizing
- `pipeline.rs`: Pipeline orchestration with fault tolerance
- `runtime.rs`: Lifecycle management and graceful shutdown

**Async Runtime**: Built on Tokio with the following characteristics:
```rust
/// Executor uses Tokio's multi-threaded runtime
/// - Work-stealing scheduler for CPU-bound tasks
/// - Async I/O for network operations  
/// - Configurable thread pool size
pub struct AsyncExecutor {
    runtime: tokio::runtime::Runtime,
    task_handles: Vec<tokio::task::JoinHandle<()>>,
}
```

**Dependencies**: `core`, `buffer`, `backpressure`, `metrics`, `error`

### Operator Modules

#### `src/operators/stateless/`
**Purpose**: Transform events without maintaining state
- `map.rs`: One-to-one transformations
- `filter.rs`: Event filtering
- `flat_map.rs`: One-to-many transformations
- `inspect.rs`: Side effects without modification

#### `src/operators/stateful/`
**Purpose**: Stateful event processing
- `reduce.rs`: Aggregation operations
- `scan.rs`: Running computations
- `group_by.rs`: Partitioned processing
- `aggregate.rs`: Statistical operations

#### `src/operators/window/`
**Purpose**: Time and count-based windowing
- `tumbling.rs`: Non-overlapping windows
- `sliding.rs`: Overlapping windows
- `session.rs`: Gap-based windows
- `watermark.rs`: Late event handling

### Connector Modules

#### `src/connectors/`
**Purpose**: Diverse data input sources with schema handling
- **File sources**: Log files, CSV, JSON with rotation detection
- **Network sources**: TCP, UDP, HTTP, WebSocket, gRPC (future)
- **Messaging**: Kafka, RabbitMQ, Redis with schema registry support
- **Generators**: Synthetic data for testing and benchmarking

**Schema Handling**:
```rust
/// Schema-aware message processing for structured data
pub trait SchemaAwareSource<T> {
    type Schema: Clone + Send + Sync;
    
    async fn get_schema(&self) -> Result<Self::Schema, SourceError>;
    async fn deserialize_with_schema(&self, data: &[u8], schema: &Self::Schema) -> Result<T, SourceError>;
}

/// Kafka connector with Avro/JSON schema support
pub struct KafkaSource<T> {
    consumer: StreamConsumer,
    schema_registry: Option<SchemaRegistry>,
    deserializer: Box<dyn MessageDeserializer<T>>,
}
```

**Future Connectors**: gRPC streaming, Apache Pulsar, AWS Kinesis
**Dependencies**: `core`, `error`, `utils` (for codecs and networking)

#### `src/sinks/`
**Purpose**: Data output destinations
- **I/O sinks**: Console, files, network
- **Databases**: PostgreSQL, MySQL, SQLite
- **Messaging**: Message queue publishers
- **Custom**: User-defined outputs

### Support Modules

#### `src/state/`
**Purpose**: State management with fault tolerance and checkpointing
- `memory.rs`: In-memory state stores with RwLock protection
- `persistent.rs`: RocksDB/SQLite backends for durability
- `checkpointing.rs`: Automatic state snapshots for recovery
- `distributed.rs`: Trait definitions for future distributed state

**Checkpointing Strategy**:
```rust
/// Defines checkpointing behavior for fault tolerance
pub trait Checkpointable {
    type Snapshot: Clone + Send + Sync;
    
    async fn create_checkpoint(&self) -> Result<Self::Snapshot, StateError>;
    async fn restore_from_checkpoint(&mut self, snapshot: Self::Snapshot) -> Result<(), StateError>;
}

/// Future-ready distributed state trait
pub trait DistributedState<K, V>: Send + Sync {
    async fn get(&self, key: &K) -> Result<Option<V>, StateError>;
    async fn put(&mut self, key: K, value: V) -> Result<(), StateError>;
    async fn replicate_to_nodes(&self, nodes: &[NodeId]) -> Result<(), StateError>;
}
```

**Dependencies**: `core`, `error` (minimal for loose coupling)

#### `src/buffer/`
**Purpose**: Internal buffering strategies
- Ring buffers for high throughput
- Bounded queues for backpressure
- Disk spill for large datasets

#### `src/backpressure/`
**Purpose**: Flow control mechanisms
- Pressure detection and monitoring
- Adaptive flow control
- Circuit breaker patterns

#### `src/metrics/`
**Purpose**: Comprehensive observability with metrics and tracing
- `collector.rs`: Lock-free metrics collection with atomic counters
- `reporter.rs`: Pluggable reporters (Prometheus, StatsD, JSON)
- `prometheus.rs`: Native Prometheus exposition format
- `tracing.rs`: Integration with `tracing` crate for structured logging
- `types.rs`: Metric type definitions and custom metric hooks

**Observability Stack**:
```rust
/// Metrics collection with custom hooks
pub struct MetricsCollector {
    counters: Arc<DashMap<String, AtomicU64>>,
    histograms: Arc<DashMap<String, Histogram>>,
    custom_reporters: Vec<Box<dyn MetricReporter>>,
}

/// Tracing integration for debugging
#[tracing::instrument(skip(self))]
pub async fn process_event(&self, event: Event<T>) -> Result<(), StreamError> {
    tracing::info!(event_id = event.id, "Processing event");
    // Processing logic with automatic span tracking
}
```

**Dependencies**: `core`, `utils` (for serialization and timing)

#### `src/error/`
**Purpose**: Comprehensive error handling with production-grade recovery
- `types.rs`: Error hierarchy using `thiserror` for ergonomic error creation
- `handlers.rs`: Pluggable error handlers with retry policies
- `recovery.rs`: Circuit breakers, exponential backoff, dead letter queues
- `reporting.rs`: Integration with `tracing` for structured logging

**Error Strategy**:
```rust
// Using thiserror for clean error definitions
#[derive(thiserror::Error, Debug)]
pub enum StreamError {
    #[error("Source connection failed: {source}")]
    SourceError { source: Box<dyn std::error::Error> },
}

// Configurable retry policies
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    max_attempts: usize,
    backoff: BackoffStrategy,
    retryable_errors: HashSet<ErrorCategory>,
}
```

**Dependencies**: `core` (minimal to avoid cascading compile issues)

#### `src/utils/`
**Purpose**: Shared utilities across all modules
- `time.rs`: High-resolution timing and duration utilities
- `sync.rs`: Lock-free data structures and synchronization primitives
- `codec.rs`: Serialization/deserialization with multiple formats (JSON, Avro, Protobuf)
- `testing.rs`: Mock implementations and test utilities
- `tracing.rs`: Logging macros and span management

**Shared Functionality**:
```rust
/// Codec registry for pluggable serialization
pub struct CodecRegistry {
    encoders: HashMap<String, Box<dyn Encoder>>,
    decoders: HashMap<String, Box<dyn Decoder>>,
}

/// Lock-free utilities for high-performance scenarios
pub mod lockfree {
    pub use crossbeam::queue::SegQueue;
    pub use dashmap::DashMap;
    pub use atomic::Atomic;
}
```

**Dependencies**: None (foundation utilities)

## Module Dependencies

### Dependency Graph (Optimized for Minimal Coupling)

```
lib.rs
├── core/* (fundamental types - no dependencies)
├── utils/* (shared utilities - no internal dependencies)
├── error/* (depends on: core)
├── buffer/* (depends on: core, utils)
├── state/* (depends on: core, error - minimal coupling)
├── metrics/* (depends on: core, utils)
├── backpressure/* (depends on: core, metrics)
├── operators/* (depends on: core, state, error)
├── connectors/* (depends on: core, error, utils)
├── sinks/* (depends on: core, error, utils)
└── engine/* (depends on: core, buffer, backpressure, metrics, error)
```

### Dependency Analysis

**Cycle Prevention**: 
- `core` and `utils` have no internal dependencies
- `error` only depends on `core` to prevent cascading issues
- `state` has minimal dependencies to avoid tight coupling

**Compile Time Optimization**:
```bash
# Check for dependency cycles
cargo tree --duplicates

# Analyze compile times
cargo build --timings
```

### Public API Surface

The main `lib.rs` exposes:

```rust
// Core types
pub use crate::core::{Event, Stream, StreamBuilder};

// Traits for extensibility
pub use crate::core::traits::{Source, Operator, Sink, Window};

// Pre-built connectors
pub use crate::connectors::{FileSource, TcpSource, HttpSource};

// Pre-built sinks
pub use crate::sinks::{ConsoleSink, FileSink, DatabaseSink};

// Configuration
pub use crate::core::config::{StreamConfig, WindowConfig, BufferConfig};

// Error types
pub use crate::error::{StreamError, Result};

// Prelude for common imports
pub mod prelude {
    pub use crate::{Stream, Event};
    pub use crate::core::traits::*;
    pub use crate::error::{StreamError, Result};
}
```

## Required Dependencies

The module structure assumes these key dependencies in `Cargo.toml`:

```toml
[dependencies]
# Async runtime
tokio = { version = "1.0", features = ["full"] }

# Error handling
thiserror = "1.0"
anyhow = "1.0"  # For application-level error handling

# Serialization
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"

# Metrics and observability  
tracing = "0.1"
tracing-subscriber = "0.3"
prometheus = "0.13"  # Optional: for Prometheus integration

# Concurrency
crossbeam = "0.8"
dashmap = "5.0"
atomic = "0.5"

# Testing
[dev-dependencies]
proptest = "1.0"
rstest = "0.18"
tokio-test = "0.4"
criterion = "0.5"  # For benchmarking

# Optional connector dependencies
kafka = { version = "0.9", optional = true }
redis = { version = "0.23", optional = true }
postgres = { version = "0.19", optional = true }

[features]
default = ["file-connectors", "console-sink"]
kafka-connector = ["kafka"]
redis-connector = ["redis"]
postgres-sink = ["postgres"]
all-connectors = ["kafka-connector", "redis-connector", "postgres-sink"]
```
```

## Documentation Strategy

### Module-Level Documentation
Each module includes:
- `README.md` with usage examples and design rationale
- Comprehensive doc comments with examples
- Architecture decision records (ADRs) for complex modules

**Example Module README Structure**:
```
# src/operators/README.md

## Operators Module

### Purpose
Stream transformation operators for RustFlow pipelines.

### Usage Examples
```rust
// Stateless operators
stream.map(|x| x * 2).filter(|x| *x > 10)

// Stateful operators with checkpointing
stream.reduce_with_state(initial_state, |acc, item| acc + item)
```

### Performance Characteristics
- Map/Filter: O(1) per event
- Reduce: O(1) per event, O(S) memory for state
- Window: O(W) memory for window size W

### Error Handling
Operators automatically retry transient errors and send permanent errors to DLQ.
```

## Testing Strategy

### Unit Tests
- Each module has comprehensive unit tests with 90%+ coverage
- Property-based testing using `proptest` for operators
- Mock implementations for external dependencies
- Snapshot testing for serialization formats

### Integration Tests  
- End-to-end pipeline tests with real connectors
- Cross-module interaction tests
- Error injection and recovery testing
- Performance regression tests with CI thresholds

### Benchmarks
- Throughput measurements: events/second under load
- Latency profiling: P50, P95, P99 percentiles
- Memory usage analysis: heap allocation patterns
- Comparative benchmarks against other streaming engines

**Example Test Structure**:
```rust
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::*;  // Fixture-based testing
    
    #[rstest]
    #[case(input1, expected1)]
    #[case(input2, expected2)]
    fn test_operator_behavior(#[case] input: TestData, #[case] expected: TestData) {
        // Test implementation
    }
    
    proptest! {
        #[test]
        fn test_operator_properties(data in prop::collection::vec(any::<i32>(), 0..1000)) {
            // Property-based test
        }
    }
}
```

## Future Considerations

### Planned Enhancements

**Distributed State (v2.0)**:
- Consistent hashing for state partitioning
- Integration with Apache Kafka for state replication
- Consensus algorithms for distributed coordination

**Advanced Connectors**:
- gRPC streaming with bi-directional flows
- Apache Pulsar with geo-replication
- Cloud-native integrations (AWS Kinesis, GCP Pub/Sub)

**Machine Learning Integration**:
- Online learning operators for real-time ML
- Model serving with TensorFlow/PyTorch integration
- Feature stores for ML pipeline integration

**Schema Evolution**:
- Automatic schema migration for Kafka/Avro
- Backward/forward compatibility checking
- Schema registry integration

### Performance Optimizations

**Zero-Copy Processing**:
- Memory-mapped files for large datasets
- SIMD instructions for vectorized operations
- Custom allocators for specific workloads

**Adaptive Systems**:
- Auto-scaling based on throughput metrics
- Dynamic operator placement and migration
- Intelligent buffering based on data patterns

## Module Structure Benefits

This architecture provides:

### 🎯 **Engineering Excellence**
- **Clear Separation of Concerns**: Each module has a single, well-defined responsibility
- **Loose Coupling**: Minimal dependencies prevent cascading compilation issues  
- **High Cohesion**: Related functionality is grouped together logically
- **Dependency Inversion**: Core abstractions don't depend on implementations

### 🔧 **Developer Experience**
- **Composability**: Modules can be combined in different ways for custom solutions
- **Extensibility**: Easy to add new operators, sources, and sinks through traits
- **Testability**: Small, focused modules with clear interfaces are easier to test
- **Discoverability**: Logical organization makes finding relevant code intuitive

### 🚀 **Operational Benefits**
- **Maintainability**: Well-organized codebase supports long-term development
- **Debuggability**: Clear module boundaries make issue isolation easier
- **Performance**: Modular design enables targeted optimizations
- **Reliability**: Fault isolation prevents cascading failures across modules

### 📊 **Metrics and Monitoring**
- **Observability**: Built-in metrics and tracing at every level
- **Alerting**: Integration with monitoring systems for proactive issue detection
- **Profiling**: Performance analysis tools for optimization
- **Compliance**: Audit trails and compliance reporting capabilities

## Development Workflow

### Module Development Process
1. **Design Phase**: Create ADR (Architecture Decision Record)
2. **Interface Definition**: Define traits and public APIs
3. **Implementation**: Write core logic with comprehensive tests
4. **Integration**: Add to pipeline and test end-to-end
5. **Documentation**: Update README and doc comments
6. **Benchmarking**: Measure performance impact

### Contribution Guidelines
```bash
# Development setup
cargo install cargo-watch cargo-tarpaulin

# Run tests with coverage
cargo tarpaulin --out Html

# Check for cycles and compile times
cargo tree --duplicates
cargo build --timings

# Benchmark before/after changes
cargo bench --baseline before
# Make changes
cargo bench --baseline after
```