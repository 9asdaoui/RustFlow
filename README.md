# RustFlow

A high-performance streaming data processing library written in Rust.

## Features

- Stream processing with operators
- Window-based operations
- State management
- Backpressure handling
- Multiple connectors (file, Kafka, HTTP, socket)
- Various sinks (file, PostgreSQL, console)

## Getting Started

```rust
use rustflow::Stream;

// Example usage will go here
```

## Architecture

- `src/stream.rs` - Core stream abstractions
- `src/operators.rs` - Stream transformation operators
- `src/window.rs` - Windowing functionality
- `src/state.rs` - State management
- `src/backpressure.rs` - Backpressure control
- `src/engine/` - Execution engine components
- `src/connectors/` - Data source connectors
- `src/sinks/` - Data output sinks

## Examples

See the `examples/` directory for usage examples.

## Benchmarks

Run benchmarks with:
```
cargo bench
```

## Testing

Run tests with:
```
cargo test
```