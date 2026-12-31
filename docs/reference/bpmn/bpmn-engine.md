---
sidebar_position: 1
description: "How ZenBPM's BPMN engine works: it follows BPMN 2.0, aims for Camunda 8 compatibility, runs in the server or as a Go library, and moves tokens through a model."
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

### Deploying a process and its versions {#deploying-a-process}

`POST /v1/process-definitions` deploys a BPMN file. Send the file itself as the request body, with the media type `application/octet-stream`.

The engine identifies a process by its BPMN process ID, the `id` attribute of the `process` element. Every deployment of a changed file for the same BPMN process ID creates a new version of that process. Versions are numbered from 1, and each version has its own key, the `processDefinitionKey`.

| Status | When | Result |
|---|---|---|
| `201 Created` | The file differs from the latest version of the process, or the process is new. | A new version is stored. The answer holds its key. |
| `200 OK` | The file is identical to the latest version of the process. Differences in XML formatting don't count. | Nothing is stored. The answer holds the key of the existing version. |
| `400 Bad Request` | The engine can't accept the file, for example because it contains an element the engine doesn't support. The message names the element type and the IDs of the elements. | Nothing is stored. |
| `409 Conflict` | The file would deploy an archived version again. See [Archiving and deleting processes](#archiving-and-deleting-processes). | Nothing is stored. |
| `415 Unsupported Media Type` | The body has another media type, such as a form upload. | Nothing is stored. |

Because an unchanged file answers `200 OK`, a deployment can be repeated safely, for example at every start of an application. [Supported BPMN elements](supported-elements/index.mdx) lists the elements the engine executes.

Which version a process instance runs on:

- Started with `bpmnProcessId`: the latest version of the process.
- Started with `processDefinitionKey`: exactly that version.
- Already running: the version it was started on. Deploying a new version doesn't change it.

<ApiOperation id="api" pointer="#/paths/~1process-definitions/post" example={true} />

#### Version tags {#version-tags}

A version tag is a name you give to a version, such as a release number. Set it on the process, in a `zenbpm:versionTag` extension element:

```xml
<bpmn:process id="order-shipping" isExecutable="true">
  <bpmn:extensionElements>
    <zenbpm:versionTag value="2.1.0" />
  </bpmn:extensionElements>
  ...
</bpmn:process>
```

Within one process, a tag identifies one file. This changes what a deployment does:

| You deploy | Result |
|---|---|
| A changed file, with a tag that an existing version already has | `400 Bad Request`. Nothing is stored. Give the changed file a new tag. |
| The unchanged file of a tagged version, with its tag | `200 OK` with the key of that version, even when newer versions exist. No version is created. |
| The unchanged file of an earlier version that has no tag | `201 Created`. The file becomes the latest version again, as a new version. |

A tag is reserved from the first attempt to deploy it, even when that deployment failed. To get past such a failure, deploy the same file again or use a new tag.

A [call activity](supported-elements/activities/call-activity.md) can use the tag to select the version of the process it calls.

### Business Key

For the correlation of process instances to external business entities `businessKey` attribute can optionally be used. This attribute allows you to efficiently identify the process instance which is associated with the business entity.

For usage please see [OpenAPI](pathname:///redocusaurus/api.yaml).

### Starting a process instance at chosen elements {#starting-at-chosen-elements}

`POST /v1/modify/start-process-instance` starts a process instance at elements you name, not at a start event. Use it to run only part of a process.

| Field | Required | Meaning |
|---|---|---|
| `processDefinitionKey` | Yes | The key of the version to start. The BPMN process ID is not accepted here. |
| `startingElementIds` | Yes | The IDs of the elements to start at. |
| `variables` | No | The variables of the new process instance. |

- The process instance starts at every element in `startingElementIds`.
- The elements before them in the model are not executed. Pass the variables they would have written in `variables`.
- An ID that doesn't belong to an element of that version is refused, and no process instance is created.
- `404 Not Found`: no process definition has this key.
- `409 Conflict`: the process is archived.

<ApiOperation id="api" pointer="#/paths/~1modify~1start-process-instance/post" example={true} />

### Archiving and deleting processes

A deployed process can be archived, which stops it, and deleted once none of its process instances is left. Both act on the whole process: the request names the key of any of its process definitions, and every version of the process, that is every process definition with its `bpmnProcessId`, is archived or deleted. The request first reads the versions of the process from the partitions, and handles those it finds the oldest first. A version deployed after that read is not included, even while the request still runs.

**Archiving** a process stops it:

- No new process instance starts from it. A request to start one, by the key of a version or by the `bpmnProcessId`, is answered with `409 Conflict`. A call activity cannot start one either, whatever its binding, and gets an incident; only a call activity which found the process just before the archival may still start a process instance of it, which runs on like one started a moment earlier. The message and timer start events and instantiating receive tasks of the process are retired.
- The running process instances of its versions, active ones, those an unresolved incident holds and those which started but have not run yet, are cancelled together with the process instances they started. A request to start a process instance which arrives while the process is being archived either starts it before the archival, which then cancels it, or is refused. A process instance started just before the archival is answered with `201 Created`: it is returned `terminated` where the archival cancelled it before it ran, and where it ran first, in the state its run reached, and the archival cancels it unless it has ended. A process instance of it which a call activity of another process started keeps running, as part of the instance which called it.
- The versions keep their process instances and their history, and are still listed, each with the moment it was archived in `archivedAt`.
- Archiving cannot be undone. Content which would deploy an archived version again is answered with `409 Conflict`: the content of the latest version while it is archived, or the content of an archived version with the version tag it carries. Content which differs from the latest version, the content of an older version without a version tag included, is deployed as a new version, which is not archived and starts process instances again; archive the process again to stop it too. As for any deployment, the content of the latest version, where it is not archived, returns that version with `200 OK`, and changed content with a version tag already in use, by an archived version or not, is refused with `400 Bad Request`.

The request first marks every version archived, so that no version starts a process instance any more, and only then cancels the process instances of each version. A request cut short, for instance when it timed out, leaves every version it marked stopped. A process instance which cannot be cancelled does not stop the cancellation of the others; the request then answers with `500 Internal Server Error`. Where the cancellation fails for several versions, the response has the status of the first failure, and its message names every one of them.

Archiving is idempotent: sent again, the request keeps the moment each version was first archived and cancels the process instances the request before did not.

<ApiOperation id="api" pointer="#/paths/~1process-definitions~1{processDefinitionKey}~1archive/post" example={true} />

**Deleting** a process removes all its versions from the engine storage, with their message and timer start events. Only a process none of whose versions has a process instance left, in whatever state, is deleted; otherwise the request is answered with `409 Conflict` and nothing is deleted. A completed or terminated process instance counts as well until the history TTL deletes it (`instanceHistoryTTL` in the [persistence configuration](../configuration.md#persistence-configuration-persistence), or the `historyTimeToLive` of the process instance); without a TTL it is kept, and so is the process. A failed process instance, which an unresolved incident holds, is not deleted by the TTL at all: resolve its incident or cancel it first, as archiving does. Reporting keeps the deleted process definitions.

The cluster forgets a deleted process: its content deployed again is a new version under a new key, numbered after the deleted versions, and the version tags of the deleted versions take other content. While a node of the cluster runs an earlier release, which cannot forget a process, the deletion is refused with `502 Bad Gateway`, or `503 Service Unavailable` while the node is still starting, and nothing is deleted. A version which a deletion cut short leaves on some partitions stays there until the deletion is sent again; where it is the archived latest version, its content deployed again is still refused, as that of an archived version. A deployment of the process which runs while it is deleted does not deploy a deleted version again: a partition refuses the key of a definition it deleted, and the deployment deploys its content as a new version.

The process is deleted on every partition of the cluster. A process instance of it which starts while the request runs can leave some versions deleted, or a version deleted on some partitions only, and the request is then answered with `409 Conflict`; send it again, with the key of a version which is left, once that process instance is gone. Archiving the process first rules this out, as no process instance starts from it any more.

<ApiOperation id="api" pointer="#/paths/~1process-definitions~1{processDefinitionKey}/delete" example={true} />

To retire a process which has process instances, archive it, and delete it once the history TTL deleted its process instances.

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

Camunda 7 diagrams are different. The engine doesn't read extensions in the `camunda` namespace, such as `camunda:class`, so the settings they carry are lost.

A diagram that contains an element the engine doesn't support is refused at deployment. See [Deploying a process and its versions](#deploying-a-process).
