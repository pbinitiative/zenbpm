---
title: "Open-source BPMN and DMN engine in Go"
description: "ZenBPM is an open-source BPMN 2.0 and DMN engine written in Go, with REST and gRPC APIs, Go and Java clients, and durable storage on rqlite."
sidebar_position: 1
sidebar_label: Introduction
---

# ZenBPM - Go BPMN Engine

ZenBPM is a next-generation, open-source Business Process Management (BPM) engine written in Go. It executes BPMN 2.0 processes and DMN decisions, runs as a server with REST and gRPC APIs, and stores its state durably in rqlite. It is dual-licensed under AGPL-3.0-or-later or a commercial Enterprise license.

ZenBPM is developed in the open by [Process Builders Initiative](https://pbinitiative.org/), an international non-profit association registered in Czechia.

You model a process in BPMN and deploy it to the engine. When a process instance reaches a service task, the engine creates a job, and a worker that you write picks it up over gRPC or REST and does the work.

ZenBPM 1.0, released in February 2026, was the first stable version. The [release notes](pathname:///blog/tags/release) list what changed in each version since.

## Quick start

Run the engine with Docker:

```bash
docker run -d -p 8080:8080 -p 9090:9090 --name zenbpm ghcr.io/pbinitiative/zenbpm
```

The REST API listens on port 8080, and the gRPC API that workers connect to listens on port 9090. Check that the engine answers:

```bash
curl http://localhost:8080/v1/process-definitions
```

An empty list means the engine is running, with nothing deployed yet.

To see more at once, the [zenbpm-examples](https://github.com/pbinitiative/zenbpm-examples) repository starts the engine, the web UI, sample processes and their workers. Stop the engine above first (`docker rm -f zenbpm`), because both use the same ports:

```bash
git clone https://github.com/pbinitiative/zenbpm-examples.git
cd zenbpm-examples/examples
docker compose up -d
```

Then open http://localhost:9000. To build ZenBPM from source instead, follow the [README](https://github.com/pbinitiative/zenbpm#build-from-source).

## Where to start

- **New to ZenBPM:** [Getting Started](category/getting-started/) runs the engine and takes a first process and a human task through it: first in the web UI without code, then over the API with a worker in Go or Java. The [how-to guides](category/how-to-guides/) cover single tasks, such as modeling and deploying a process. [BPM concepts](explanation/bpm-concepts.md) explains BPMN, processes, tokens, jobs and workers. [Examples](pathname:///examples) lists everything you can run, from the code behind these pages to complete applications.
- **Coming from Camunda:** [ZenBPM vs Camunda 8](pathname:///compare/camunda-8) and [ZenBPM vs Camunda 7 and its forks](pathname:///compare/camunda-7) show what carries over and what changes. The [terminology mapping](explanation/bpm-concepts.md#terminology-mapping) translates the terms, and [supported elements](reference/bpmn/supported-elements/index.mdx) lists the BPMN elements ZenBPM runs.
- **Running it in production:** the [configuration](reference/configuration.md), [cluster](reference/cluster.md), [storage](reference/storage.md) and [observability](reference/observability.md) references cover settings, clustering, backup and restore, and monitoring.

Weighing ZenBPM against other engines? [How ZenBPM compares](pathname:///compare) sets it next to Camunda 8, the Camunda 7 forks, Flowable and Temporal, and the [FAQ](pathname:///faq) answers common questions.

## Key Features

- **Cloud-Native Architecture**: Designed for cloud environments with containerization and orchestration support
- **Lightweight Design**: Minimal resource footprint with fast startup time and efficient execution
- **BPMN 2.0 Support**: Executes standard BPMN 2.0 processes, including subprocesses, call activities, multi-instance activities, and timer, message and error events ([supported elements](reference/bpmn/supported-elements/index.mdx))
- **DMN Support**: Evaluates decision tables, literal expressions and decision requirements graphs, on their own or from business rule tasks ([supported elements](reference/dmn/supported-elements/index.md))
- **Job Workers**: Workers pick up jobs over gRPC or REST, with retries, backoff and job locks, and official [Go and Java clients](static/client-libraries.mdx) are available
- **REST API**: Comprehensive REST API for process management
- **gRPC Interface**: High-performance gRPC interface for system integration
- **Distributed Architecture**: Support for clustering and distributed execution
- **Persistence**: Durable state storage using rqlite
- **Observability**: Integrated with OpenTelemetry for tracing and metrics

## Architecture

ZenBPM is built with a modular architecture:

- **BPMN Engine**: Core component that executes process definitions, manages process instances, and handles task execution
- **DMN Engine**: Decision Model and Notation (DMN) engine that evaluates business rules and decision tables
- **Storage Layer**: Manages persistence of process state
- **API Layer**: Provides REST and gRPC interfaces
- **Cluster Management**: Coordinates distributed execution

The [architecture overview](explanation/architecture/architecture-overview.md) explains how they fit together.

## API Reference

ZenBPM provides both REST and gRPC APIs:

- **REST API**: Documented in OpenAPI format: [documentation](static/openapi.mdx), [specification](pathname:///redocusaurus/api.yaml)
- **gRPC API**: Defined in Protocol Buffers format: [specification](pathname:///zenbpm.proto)
