# ZenBPM: open-source BPMN and DMN engine in Go

Website: [zenbpm.org](https://zenbpm.org/) · Documentation: [zenbpm.pbinitiative.org](https://zenbpm.pbinitiative.org/)

ZenBPM is a next-generation, open-source Business Process Management (BPM) engine written in Go. It executes BPMN 2.0 processes and DMN decisions, runs as a server with REST and gRPC APIs, and stores its state durably in rqlite. It is dual-licensed under AGPL-3.0-or-later or a commercial Enterprise license.

You model a process in BPMN and deploy it to the engine. When a process instance reaches a service task, the engine creates a job, and a worker that you write picks it up over gRPC or REST and does the work.

ZenBPM 1.0, released in February 2026, was the first stable version. The [release notes](https://zenbpm.pbinitiative.org/blog/tags/release) list what changed in each version since.

## Quick start

Run the engine with Docker:

```bash
docker run -d -p 8080:8080 -p 9090:9090 --name zenbpm ghcr.io/pbinitiative/zenbpm
```

The REST API listens on port 8080, and the gRPC API that workers connect to listens on port 9090. Check that the engine answers:

```bash
curl http://localhost:8080/v1/process-definitions
```

An empty list means the engine is running, with nothing deployed yet. The [Getting Started guide](https://zenbpm.pbinitiative.org/category/getting-started) takes it from there: deploy a first process, write a worker and orchestrate human tasks.

To run the engine with your own configuration file, mount it and point `CONFIG_FILE` at it:

```bash
docker run -d -p 8080:8080 -p 9090:9090 -v "$PWD/conf.yaml:/var/zenbpm/conf.yaml" -e CONFIG_FILE=/var/zenbpm/conf.yaml --name zenbpm ghcr.io/pbinitiative/zenbpm
```

[`conf/zenbpm/conf-dev.yaml`](conf/zenbpm/conf-dev.yaml) is an example, and the [configuration reference](https://zenbpm.pbinitiative.org/reference/configuration) lists every setting with its environment variable.

## Features

- **BPMN 2.0**: subprocesses, call activities, multi-instance activities, and timer, message and error events ([supported elements](https://zenbpm.pbinitiative.org/reference/bpmn/supported-elements/))
- **DMN**: decision tables, literal expressions and decision requirements graphs, evaluated on their own or from business rule tasks ([supported elements](https://zenbpm.pbinitiative.org/reference/dmn/supported-elements))
- **Job workers**: workers pick up jobs over gRPC or REST, with retries, backoff and job locks ([jobs](https://zenbpm.pbinitiative.org/reference/jobs)). Official Go and Java clients are available.
- **REST and gRPC APIs**: REST to deploy processes, start instances, query state and drive user tasks; gRPC for workers
- **Clustering**: nodes coordinate through Raft, data is split into partitions that each live in a replicated rqlite cluster, and the whole cluster can be backed up and restored ([cluster](https://zenbpm.pbinitiative.org/reference/cluster))
- **Observability**: Prometheus metrics, OpenTelemetry traces, and health endpoints for orchestrators and load balancers ([observability](https://zenbpm.pbinitiative.org/reference/observability))
- **Web UI**: [ZenBPM UI](https://github.com/pbinitiative/zenbpm-ui), a community frontend for managing definitions, instances, decisions and incidents

## Coming from Camunda?

ZenBPM runs BPMN files from any modeler, Camunda Modeler included, and reads Camunda's `zeebe:` extensions for task headers and execution listeners. It uses the same external-worker model as Camunda 8. [BPM concepts](https://zenbpm.pbinitiative.org/explanation/bpm-concepts#terminology-mapping) maps the terms between ZenBPM, Camunda 8 and Camunda 7.

## APIs and clients

- **REST API**: [OpenAPI specification](openapi/api.yaml) and [reference documentation](https://zenbpm.pbinitiative.org/static/openapi)
- **gRPC API**: [Protocol Buffers definition](pkg/zenclient/proto/zenbpm.proto)
- **Go client**: package [`github.com/pbinitiative/zenbpm/pkg/zenclient`](pkg/zenclient)
- **Java client**: [pbinitiative/zenbpm-java-client](https://github.com/pbinitiative/zenbpm-java-client)

The [client libraries page](https://zenbpm.pbinitiative.org/static/client-libraries) shows both clients in use.

## Architecture

ZenBPM is built from a few parts:

- **BPMN engine**: executes process definitions, manages process instances and creates jobs for workers
- **DMN engine**: evaluates decisions and decision tables
- **Storage layer**: keeps process state in rqlite
- **API layer**: serves the REST and gRPC APIs
- **Cluster management**: coordinates the nodes of a cluster

The [architecture overview](https://zenbpm.pbinitiative.org/explanation/architecture/architecture-overview) explains how they fit together.

## Build from source

You need Go, at the version set in [`go.mod`](go.mod), and make.

```bash
git clone https://github.com/pbinitiative/zenbpm.git
cd zenbpm
make run    # start the engine with the dev configuration
make test   # run the tests
```

To build and run your own Docker image:

```bash
make docker-build-local
docker run --rm zenbpm:local
```

The application version is stored in [`VERSION`](VERSION). During the build, it is compared without the `v` prefix against `openapi/api.yaml` `info.version`. [DEVELOPMENT.md](DEVELOPMENT.md) covers the coding standards and SQL migrations.

## Documentation

The full documentation is at [zenbpm.pbinitiative.org](https://zenbpm.pbinitiative.org). Good places to start are [Getting Started](https://zenbpm.pbinitiative.org/category/getting-started), [BPM concepts](https://zenbpm.pbinitiative.org/explanation/bpm-concepts) and the [configuration reference](https://zenbpm.pbinitiative.org/reference/configuration).

[How ZenBPM compares](https://zenbpm.pbinitiative.org/compare) sets ZenBPM next to Camunda 8, the Camunda 7 forks, Flowable and Temporal, and the [FAQ](https://zenbpm.pbinitiative.org/faq) answers common questions.

## Community and contributing

Ask questions in [GitHub Discussions](https://github.com/pbinitiative/zenbpm/discussions) and report bugs in [Issues](https://github.com/pbinitiative/zenbpm/issues). Contributions are welcome: [CONTRIBUTING.md](CONTRIBUTING.md) explains how, and contributors sign a Contributor License Agreement with their first pull request.

## License

ZenBPM is dual-licensed under the [GNU Affero General Public License v3.0 or later](LICENSE-AGPL.md) and a commercial [Enterprise license](LICENSE-ENTERPRISE.md) for organizations that don't want the AGPL's obligations. [LICENSE.md](LICENSE.md) has the details, and [LICENSING.md](LICENSING.md) lists the files that are MIT-licensed from rqlite. For an Enterprise license, [contact the Process Builders Initiative](https://pbinitiative.org/contact-us).
