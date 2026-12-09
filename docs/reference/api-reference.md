---
sidebar_position: 100
description: "An overview of ZenBPM's REST and gRPC APIs, with links to the OpenAPI specification, the REST API reference and the Protocol Buffer definitions."
---

# API Overview

ZenBPM provides comprehensive APIs for interacting with the BPMN engine. This section documents the available APIs and how to use them.

## Available APIs

ZenBPM offers two primary API interfaces:

- **REST API**: HTTP-based API for web applications and general integration
- **gRPC API**: High-performance RPC framework for system-to-system communication

## REST API

The REST API follows standard RESTful principles

- See the [OpenAPI specification](pathname:///redocusaurus/api.yaml)
- See the [OpenApi documentation](/openapi-api)

> ⚠️ **Upgrade note:** releases up to and including 1.10.0 ignored `sortBy=createdAt` on
> `GET /v1/jobs`, `sortBy=name` on `GET /v1/process-definitions` and `sortBy=incidentCount` on
> `GET /v1/process-definitions/statistics`, and listed the newest key first. These sorts now apply,
> ascending unless `sortOrder` says otherwise. A client which sends one of them without `sortOrder`
> therefore gets the oldest job, the first name or the fewest instances with an incident first; send
> `sortOrder=desc` for the opposite.

### Temporary unavailability

While a node or the cluster starts, and while a partition changes its leader, requests which need that
partition are answered with `503` and the code `UNAVAILABLE`. The condition passes: repeat the request later.

A `503` to a request which changes something does not say that nothing was changed, as the change may have
been applied before the partition became unavailable. Repeat it as the description of the operation says about
a request whose outcome is unknown: completing a job, for example, is idempotent, and failing one is with its
`deliveryToken`. Creating a process instance is not, so check for the instance, for example by its business
key, before creating it again.

Finding the instance shows that it was created, provided it can be told apart from earlier instances with the
same business key. Not finding it shows nothing: the listing may be answered by a node which has not applied
the change yet, and a change which was under way when the partition lost its leader may be applied by the next
leader only after the check. Creating the instance again can therefore leave two instances with the same
business key. Checking again later lowers that risk but does not remove it, and nothing in the API makes the
creation idempotent: repeat it only where a second instance can be tolerated, or cancelled once it is found.

> ⚠️ **Upgrade note:** releases up to and including 1.10.0 answered this condition with `500` or `502`,
> depending on the endpoint, and listings of a cluster which had not formed a partition yet with an empty page.
> A client which retries on these statuses has to retry on `503`. While the nodes of a cluster are upgraded
> one after the other, a node still on the older release does not know the answer of an upgraded one: it
> answers `500` where it answered `502` for a job whose partition just changed its leader, and a worker
> connected to it gets such a failure without `JOB_STREAM_ERROR_CODE_LEADER_UNAVAILABLE`. Keep retrying on
> `500` and `502` until every node is upgraded.

## gRPC API

The gRPC API provides similar functionality to the REST API but with the performance benefits of gRPC. It's defined using Protocol Buffers.

- See the [Protocol Buffer definitions ](pathname:///zenbpm.proto)
