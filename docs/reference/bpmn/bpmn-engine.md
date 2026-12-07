---
sidebar_position: 1
---

import ApiOperation from "@theme/ApiOperation";

# BPMN engine

BPMN engine tries to adhere to the [bpmn 2 specification](https://www.omg.org/spec/BPMN/2.0.2/PDF) and be compatible with [Camunda 8](https://docs.camunda.io/).
The engine can be used through the ZenBPM platform or as a [standalone library](https://pkg.go.dev/github.com/pbinitiative/zenbpm/pkg/bpmn).

The engine is fully instrumented via [OpenTelemetry](https://opentelemetry.io/):

- Tracing: Each process, token, and flow node has spans.
- Metrics: Tracks counts of started, ended processes, worker executions etc.

## Storage

The engine uses a storage interface to interact with storage systems. ZenBPM platform implements a solution based on RqLite database. The codebase also provides a default implementation for in [memory storage](https://pkg.go.dev/github.com/pbinitiative/zenbpm/pkg/storage/inmemory) that is used by the engine's Unit tests.

See [Variables](./variable-mapping.md) for variable propagation and output mapping rules.

## Node processing in the engine

Internally the engine uses "Tokens" as a pointers that traverse the diagram and represent execution state.
Tokens are manipulated based on node logic (e.g., split for gateways, wait for messages/timers).
One loop through the engine's main loop means processing the token's flow node and outgoing sequence flows.

### Execution Tokens

Tokens (ExecutionToken) track progress through flow nodes:

- `Key`: Unique identifier.
- `ElementId`: ID of the current BPMN element.
- `State`: Running, Waiting, Completed, Failed.

### Exclusive Gateway example

The following example shows processing of an Exclusive Gateway.

```mermaid
flowchart LR
 subgraph s1["Token execution"]
        n0["Previous node"]
        n1["Exclusive gateway"]
        n2["Node2"]
        n3["Node3"]
  end
    n0 -->|Token key 42 running|n1
    n1 L_n1_n2_0@-->|Token key:42</br>state:running|n2
    n1 --> n3

    n1@{ shape: diam}
     n0:::Hidden
     n2:::Hidden
     n3:::Hidden
    classDef Hidden stroke-width:1px, stroke-dasharray:none, opacity: 10%
    linkStyle 0 opacity: 50%

    L_n1_n2_0@{ animation: fast }
```

Since Exclusive Gateway cannot create parallel flows the token gets reused and continues to flow through the diagram.

### Parallel Gateway example

The following example shows processing of a Parallel Gateway.

```mermaid
flowchart LR
 subgraph s1["Token execution"]
        n0["Previous node"]
        n1["Parallel gateway"]
        n2["Node2"]
        n3["Node3"]
  end
    n0 L_n0_n1_0@-->|Token key:42</br>state:completed|n1
    n1 L_n1_n2_0@-->|Token key:43</br>state:running|n2
    n1 L_n1_n3_0@-->|Token key:44</br>state:running|n3

    n1@{ shape: diam}
     n0:::Previous
     n2:::Hidden
     n3:::Hidden
    classDef Hidden stroke-width:1px, stroke-dasharray:none, opacity: 10%
    classDef Previous stroke-width:1px, stroke-dasharray:none, opacity: 50%
    linkStyle 0 opacity: 50%

    L_n1_n2_0@{ animation: fast }
    L_n1_n3_0@{ animation: fast }
```

To keep track of the parallel executions the token that activated the gateway is completed and outgoing parallel flows get assigned a new tokens that each represents a parallel execution flow.

## Interacting with the BPMN engine

### Business Key

For the correlation of process instances to external business entities `businessKey` attribute can optionally be used. This attribute allows you to efficiently identify the process instance which is associated with the business entity.

For usage please see [OpenAPI](pathname:///redocusaurus/api.yaml).

### Archiving and deleting process definitions

A deployed process definition can be archived, which stops it, and deleted once none of its process instances is left.

**Archiving** a process definition stops it:

- No new process instance starts from it. A request to start one by its key is answered with `409 Conflict`, a call activity bound to its version or version tag cannot start one either, and its message and timer start events and instantiating receive tasks are retired.
- Its running process instances, active ones and those an unresolved incident holds, are cancelled together with the process instances they started. A process instance of it which a call activity of another process definition started keeps running, as part of the instance which called it.
- The newest version of the process which is not archived takes its place for new process instances: a process instance started by the `bpmnProcessId`, or by a call activity bound to the latest version, takes it, and its message and timer start events take over. The listing of the latest versions (`onlyLatest`) still shows the archived definition where it is the newest version of its process.
- The process definition keeps its process instances and their history, and is still listed, with the moment it was archived in `archivedAt`.
- Deploying the same content again, while the archived definition is the latest version of its process, restores it.

Archiving is idempotent: sent again, the request keeps the moment of the first archival and cancels the process instances the request before did not, for instance when it timed out.

<ApiOperation id="api" pointer="#/paths/~1process-definitions~1{processDefinitionKey}~1archive/post" example={true} />

**Deleting** a process definition removes it from the engine storage, with its message and timer start events. Only a process definition none of whose process instances is left, in whatever state, is deleted; otherwise the request is answered with `409 Conflict`. A completed or terminated process instance counts as well until the history TTL deletes it (`instanceHistoryTTL` in the [persistence configuration](../configuration.md#persistence-configuration-persistence), or the `historyTimeToLive` of the process instance); without a TTL it is kept, and so is the definition. A failed process instance, which an unresolved incident holds, is not deleted by the TTL at all: resolve its incident or cancel it first, as archiving does. Where the deleted definition was the latest version of its process, the newest version which is not archived takes its place, as it does on archiving. Reporting keeps the deleted definition.

The process definition is deleted on every partition of the cluster. A process instance of it which starts while the request runs can leave it deleted on some partitions only, and the request is then answered with `409 Conflict`; send it again once that process instance is gone. Archiving the definition first rules this out, as no process instance starts from it any more.

<ApiOperation id="api" pointer="#/paths/~1process-definitions~1{processDefinitionKey}/delete" example={true} />

To retire a process definition which has process instances, archive it, and delete it once the history TTL deleted its process instances.

## Workers

## XML parser

TODO: add information about how we are parsing xml definitions of processes

ZenBPM-specific extension elements (task definitions, input/output mappings, etc.) use the `zenbpm` namespace:

```xml
xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0"
```

:::tip[Migrating from Camunda 8]
Diagrams using the `zeebe` namespace (`xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"`) are also accepted — extension elements such as `zeebe:taskDefinition` and `zeebe:ioMapping` work as their `zenbpm` counterparts.
:::
