---
title: "ZenBPM: open-source BPMN and DMN engine in Go"
description: "ZenBPM is an open-source BPMN 2.0 and DMN engine written in Go, with REST and gRPC APIs, Go and Java clients, and durable storage on rqlite."
sidebar_position: 1
sidebar_label: Introduction
---

# ZenBPM - Go BPMN Engine

ZenBPM is a next-generation, open-source Business Process Management (BPM) engine written in Go. It executes BPMN 2.0 processes and DMN decisions, runs as a server with REST and gRPC APIs, and stores its state durably in rqlite. It is dual-licensed under AGPL-3.0-or-later or a commercial Enterprise license.

It provides a lightweight, cloud-ready platform for defining, deploying, and executing business processes with minimal overhead and maximum flexibility.

ZenBPM 1.0, released in February 2026, was the first stable version. The [release notes](pathname:///blog/tags/release) list what changed in each version since.

Weighing ZenBPM against other engines? [How ZenBPM compares](pathname:///compare) sets it next to Camunda 8, the Camunda 7 forks, Flowable and Temporal, and the [FAQ](pathname:///faq) answers common questions.

## What is BPMN?

Business Process Model and Notation (BPMN) is a graphical representation for specifying business processes in a business process model. It provides businesses with a standard notation that is readily understandable by all business stakeholders.

## Key Features

- **Cloud-Native Architecture**: Designed for cloud environments with containerization and orchestration support
- **Lightweight Design**: Minimal resource footprint with fast startup time and efficient execution
- **BPMN 2.0 Support**: Executes standard BPMN 2.0 processes, including subprocesses, call activities, multi-instance activities, and timer, message and error events ([supported elements](reference/bpmn/supported-elements/index.mdx))
- **DMN Support**: Evaluates decision tables, literal expressions and decision requirements graphs, on their own or from business rule tasks ([supported elements](reference/dmn/supported-elements/index.md))
- **Job Workers**: Workers pick up jobs over gRPC or REST, with retries, backoff and job locks, and official [Go and Java clients](static/client-libraries.md) are available
- **REST API**: Comprehensive REST API for process management
- **gRPC Interface**: High-performance gRPC interface for system integration
- **Distributed Architecture**: Support for clustering and distributed execution
- **Persistence**: Durable state storage using rqlite
- **Observability**: Integrated with OpenTelemetry for tracing and metrics

## Running ZenBPM

New to ZenBPM? Start with [Getting Started](category/getting-started/).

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

You can run ZenBPM in a Docker container:

```bash
docker run -d -p 8080:8080 -p 9090:9090 --name zenbpm ghcr.io/pbinitiative/zenbpm
```

## Architecture

ZenBPM is built with a modular architecture:

- **BPMN Engine**: Core component that executes process definitions, manages process instances, and handles task execution
- **DMN Engine**: Decision Model and Notation (DMN) engine that evaluates business rules and decision tables
- **Storage Layer**: Manages persistence of process state
- **API Layer**: Provides REST and gRPC interfaces
- **Cluster Management**: Coordinates distributed execution

## API Reference

ZenBPM provides both REST and gRPC APIs:

- **REST API**: Documented in OpenAPI format: [documentation](static/openapi.mdx), [specification](pathname:///redocusaurus/api.yaml)
- **gRPC API**: Defined in Protocol Buffers format: [specification](pathname:///zenbpm.proto)
