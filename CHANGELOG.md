# Changelog

All notable changes to ORMDB are documented in this file. The documentation site
keeps a copy in `documentation/docs/changelog.md`.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial public release
- Core database engine with ACID transactions
- GraphQuery API for efficient data fetching
- Relation includes with configurable depth
- Row-level security (RLS) support
- Change Data Capture (CDC) streaming
- Rust, TypeScript, and Python clients
- Raft replication: mutations go through Raft on the leader, with linearizable
  reads (ReadIndex), selectable read-consistency modes and deterministic commit
  timestamps across nodes; Jepsen-style tests including leader failover
- Snapshot graph fetch backed by a commit-timestamp oracle
- ORMDB Studio web UI and the HTTP gateway

### Security

- **Authentication System**
  - API Key authentication (`ORMDB_API_KEYS` environment variable)
  - Bearer token authentication (`ORMDB_TOKENS` environment variable)
  - JWT authentication with configurable secret/public key
  - Pluggable authenticator architecture

- **Authorization & Access Control**
  - Capability-based access control with entity scoping
  - Fine-grained read/write/delete/admin permissions
  - Wildcard capabilities (`read:*`, `write:User`)
  - Row-level security (RLS) policy integration

- **Transport Security**
  - TLS support for client-server communication
  - TLS support for Raft cluster communication
  - Rate limiting to prevent abuse
  - Connection limiting

- **Security Hardening**
  - Query budget enforcement (max depth, entities, edges)
  - Message size limit (4 MB) to prevent DoS
  - Parser recursion limit (100) to prevent stack overflow
  - Field count limit (10,000) per entity
  - Error message sanitization to prevent information disclosure

- **Audit Logging**
  - File-based audit logger with NDJSON format
  - Logs authentication, queries, mutations, and access denied events
  - Environment variable configuration (`ORMDB_AUDIT_FILE`)

[Unreleased]: https://github.com/incredlabs/ormdb/commits/main
