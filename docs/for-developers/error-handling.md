---
sidebar_position: 10
description: "For contributors: how ZenBPM's Go code wraps errors in ZenError so that its REST API returns the right HTTP status code."
---

# Error handling

In ZenBPM, in addition to idiomatic Go error handling, we need to return correct HTTP status codes from our exposed REST API.
Often, the error handling happens deep in lower layers of the backend, including behind gRPC calls.
In REST controllers, we often lack the information to decide whether to return `NOT_FOUND` (404), `UNAVAILABLE` (503), or something else.
To solve this, we created a simple error composition to encapsulate an error code. It also implements the `error` interface:
```go
type ZenError struct {
    Code ZenErrorCode
    err  error
}

func (zenError *ZenError) Error() string {
    return zenError.err.Error()
}
```

There already exists functions that create certain type of the errors, for example:
```go
func ClusterError(err error) *ZenError {
	return &ZenError{ClusterErrorCode, err}
}

func NotFound(err error) *ZenError {
	return &ZenError{NotFoundCode, err}
}

// etc
```

So if you want to create a new error that would be mapped to some yet unsupported HTTP status code you can just add a new `ZenErrorCode`
and a corresponding function that creates that error.

Then in the code you would create such error, for example as:
```go
err := zenerr.NotFound(fmt.Errorf("failed to find process instance %d", req.GetProcessInstanceKey()))
return nil, err
```

If you need to serialize and send the error via GRPC then you can simply call `err.ToProtoError()`:
```go
if engine == nil {
    err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
	return &proto.GetProcessInstanceResponse{
	    Error: err.ToProtoError(),
    }, nil
}
```

From the other side where you make the GRPC call you can wrap the GRPC `Error` to `ZenError`:
```go
if resp != nil && resp.Error != nil {
    e := fmt.Errorf("failed to get process instance from partition %d", partitionId)
    return nil, nil, zenerr.ToZenError(resp.Error, e)
}
```

Finally that's how you can decide what REST error response to return based on the particular `ZenError`:
```go
instance, activeElementInstances, err := s.node.GetProcessInstance(ctx, request.ProcessInstanceKey)
if err != nil {
	var zerr *zenerr.ZenError
	if errors.As(err, &zerr) {
        switch zerr.Code {
        case zenerr.ClusterErrorCode:
            return public.GetProcessInstance502JSONResponse(zerr.ToApiError()), nil
        case zenerr.NotFoundCode:
            return public.GetProcessInstance404JSONResponse(zerr.ToApiError()), nil
        case zenerr.UnavailableCode:
            return public.GetProcessInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
        default:
            return public.GetProcessInstance500JSONResponse(zerr.ToApiError()), nil
        }
    }
    return public.GetProcessInstance500JSONResponse(zenerr.TechnicalError(err).ToApiError()), nil
}
```

## A partition which is unavailable for the moment

While a node or the cluster starts, and while a partition changes its leader, a request can meet a partition
nobody serves at the moment. The condition passes by itself, so every endpoint answers it with `UNAVAILABLE`
(503), and it is not reported to error tracking. It is told apart where it is met:

| What was met | Classified by |
|---|---|
| No leader is known, the partition has not formed yet, no healthy node hosts it, or no local partition is initialized | the routing itself: `ClientManager.PartitionLeader`, `state.Cluster.GetPartitionFollower`, `state.Cluster.GetLeastStressedPartitionLeader` and `Controller.GetReadOnlyDB` fail with `zenerr.Unavailable` |
| The node could not be reached, or not in time | `callFailure` in `internal/cluster/node.go` |
| The node asked does not lead or host the partition (any more), or has not initialized it | the RPC in `internal/cluster/server`, which answers `zenerr.Unavailable` |
| The store of the partition is not open, or lost its lead while the engine wrote | `partition.Failure`, which recognises the errors of the store |

Wrap a routing failure with `routingFailure`, or `keyRoutingFailure` when a client-supplied key was routed, and
a failure of the engine or the database with `partition.Failure`; both leave every other failure a
`CLUSTER_ERROR` (502) or `TECHNICAL_ERROR` (500). An error of the engine has to carry its cause (`%w` or
`errors.Join`), otherwise a lost lead cannot be recognised and is answered with `500`.

A deployment has two `UNAVAILABLE` of its own, which are not such a partition and are answered with 503 as
well, as the same request is accepted later. An allocation the cluster leader could not confirm, or refused
because a member has not announced its version yet (`AllocateProcessDefinition`), passes like a partition does,
when the leader is known again or the member is back or upgraded, and is not reported either. A deployment whose
timer expressions the node could not check (`bpmn.ErrTimerExpressionsNotChecked`) is the one
`createProcessDefinitionErrorResponse` reports to error tracking, as it may take a restart of the node to end.

A partition whose initialization failed for good (`NodePartitionStateError`) is not told apart from one which is
still initializing: requests which need it are answered with 503 until the node is restarted. So that this does
not go unnoticed, the controller reports it to error tracking once, when the state is recorded (`reportGivenUp`):
when the write of the state is acknowledged, or when the controller finds the state afterwards, as a write can be
committed without its acknowledgement arriving.

A 503 to a mutation does not say that nothing was written: a leader which loses its lead while it writes, or the
connection to it, may have committed the write. Do not repeat the mutation inside the engine unless it is
idempotent, as a deployment is.

## Keys of a partition the cluster does not have

A key encodes the partition of its entity, and a request routed by it goes to that partition. A partition
missing from the cluster state usually means no leader is known yet, an `UNAVAILABLE` (503) to retry; but
a key naming a partition the cluster does not have and is not going to form, such as partition 0, can
never name anything, and retrying it never passes.

Partition routing tells the two apart. `ClientManager.PartitionLeader` and `state.Cluster.GetPartitionFollower`
fail with an error wrapping `zenerr.ErrPartitionAbsent` for a partition the cluster does not have and is
not going to form (see `state.Cluster.PartitionAbsent`); they only check when they find no leader or
follower, so routing a key costs nothing more. Classify the routing failure of a client-supplied key with
`keyRoutingFailure`, which answers `NOT_FOUND` for an absent partition and `UNAVAILABLE` for one without a
leader. Do not wrap the routing error in `zenerr.Unavailable` yourself: that turns an absent partition back
into a 503 to retry forever.

```go
partition := zenflake.GetPartitionId(processInstanceKey)
client, err := node.client.PartitionLeader(partition)
if err != nil {
    return keyRoutingFailure("process instance", processInstanceKey, fmt.Errorf("failed to get client: %w", err))
}
```

An endpoint listing what belongs to the entity, which answers an unknown key of an existing partition
with an empty page, answers such a key with the same empty page: check
`errors.Is(err, zenerr.ErrPartitionAbsent)` on the routing error.

## Errors originating outside of handlers

Not every API error is produced by a handler. The OpenAPI request-validation
middleware (`internal/rest/middleware.OpenAPIValidator`) rejects invalid
requests before they reach a handler and answers with the same `Error` JSON
shape. Its `code` values come from the same `zenerr.ZenErrorCode` vocabulary
(`ZenErrorCode.ToString()`), so middleware and handlers can never drift apart:

| HTTP status | `code` |
|---|---|
| 400 | `BAD_REQUEST` |
| 404 | `NOT_FOUND` |
| 405 | `METHOD_NOT_ALLOWED` |
| 413 | `PAYLOAD_TOO_LARGE` |
| 415 | `UNSUPPORTED_MEDIA_TYPE` |
| anything else | `TECHNICAL_ERROR` |

When you add a new error code that the middleware should emit, add it to
`zenerr.ZenErrorCode` first and map it in `errorCodeForStatus`.
