# ZenBPM - Go BPMN Engine

ZenBPM is a next-generation, open-source Business Process Management (BPM) engine written in Go. It executes BPMN 2.0 processes and DMN decisions, runs as a server with REST and gRPC APIs, and stores its state durably in rqlite. It is dual-licensed under AGPL-3.0-or-later or a commercial Enterprise license.

It provides a lightweight, cloud-ready platform for defining, deploying, and executing business processes with minimal overhead and maximum flexibility.

ZenBPM 1.0, released in February 2026, was the first stable version. The [release notes](https://zenbpm.pbinitiative.org/blog/tags/release) list what changed in each version since.

## What is BPMN?

Business Process Model and Notation (BPMN) is a graphical representation for specifying business processes in a business process model. It provides businesses with a standard notation that is readily understandable by all business stakeholders.

## Key Features

- **Cloud-Native Architecture**: Designed for cloud environments with containerization and orchestration support
- **Lightweight Design**: Minimal resource footprint with fast startup time and efficient execution
- **BPMN 2.0 Support**: Executes standard BPMN 2.0 processes, including subprocesses, call activities, multi-instance activities, and timer, message and error events ([supported elements](https://zenbpm.pbinitiative.org/reference/bpmn/supported-elements))
- **DMN Support**: Evaluates decision tables, literal expressions and decision requirements graphs, on their own or from business rule tasks ([supported elements](https://zenbpm.pbinitiative.org/reference/dmn/supported-elements))
- **Job Workers**: Workers pick up jobs over gRPC or REST, with retries, backoff and job locks, and official [Go and Java clients](https://zenbpm.pbinitiative.org/static/client-libraries) are available
- **REST API**: Comprehensive REST API for process management
- **gRPC Interface**: High-performance gRPC interface for system integration
- **Distributed Architecture**: Support for clustering and distributed execution
- **Persistence**: Durable state storage using rqlite
- **Observability**: Integrated with OpenTelemetry for tracing and metrics

## Getting Started

New to ZenBPM? Start with the [Getting Started guide](https://zenbpm.pbinitiative.org/category/getting-started) in the documentation.

### Installation

```bash
# Clone the repository
git clone git@github.com:pbinitiative/zenbpm.git

# Start application
cd zenbpm
make run

# Run tests
make test
```

### Docker

You can run ZenBPM in a prebuild Docker container:

```bash
docker run -d -p 8080:8080 -p 9090:9090 --name zenbpm ghcr.io/pbinitiative/zenbpm
```

To import configs into zen docker image use something like:

```bash
  -e CONFIG_FILE=/var/zenbpm/conf-dev.yaml -v ./conf/zenbpm/conf-dev.yaml:/var/zenbpm/conf-dev.yaml
```

If you want to build and run your own Docker container:

```bash
make docker-build-local
docker run --rm zenbpm:local
```

The application version is stored in [`VERSION`](VERSION). During the build, it is compared without the `v` prefix against `openapi/api.yaml` `info.version`.

## Architecture

ZenBPM is built with a modular architecture:

- **BPMN Engine**: Core component that executes process definitions, manages process instances, and handles task execution
- **DMN Engine**: Decision Model and Notation (DMN) engine that evaluates business rules and decision tables
- **Storage Layer**: Manages persistence of process state
- **API Layer**: Provides REST and gRPC interfaces
- **Cluster Management**: Coordinates distributed execution

## API Reference

ZenBPM provides both REST and gRPC APIs:

- **REST API**: Documented in OpenAPI format: [specification](/openapi/api.yaml) [documentation](https://pbinitiative.github.io/zenbpm-docusaurus/openapi)
- **gRPC API**: Defined in Protocol Buffers format: [specification](/pkg/client/proto/zenbpm.proto)

## Documentation

ZenBPM documentation can be found at [zenbpm.pbinitiative.org](https://zenbpm.pbinitiative.org).
