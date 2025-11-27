# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2025-11-27

### Added

- Initial release of async-pgmq
- Async-first PostgreSQL Message Queue (PGMQ) client using the Socketry async ecosystem
- Core queue operations:
  - `send` - Send messages to a queue
  - `read` - Read messages from a queue
  - `read_with_poll` - Long-polling message reads with automatic retries
  - `archive` - Archive messages after processing
  - `delete` - Delete messages from a queue
  - `pop` - Atomic read and delete operation
- Queue management:
  - `create_queue` - Create new queues
  - `drop_queue` - Drop existing queues
  - `purge_queue` - Remove all messages from a queue
  - `set_vt` - Update message visibility timeout
- Connection pooling with async-pool for high concurrency
- Comprehensive error handling with custom exception types
- Full YARD documentation
- Extensive test suite (unit and integration tests)
- Type signatures (RBS) support
- Benchmarking tools for performance testing
- Examples and usage documentation

### Features

- Fiber-based concurrency with async/await patterns
- Automatic connection management and pooling
- Configurable visibility timeouts and polling intervals
- JSON message serialization with Oj
- Thread-safe operations
- PostgreSQL 12+ compatibility

[0.1.0]: https://github.com/jarekplonski/async-pgmq/releases/tag/v0.1.0
