package zenerr

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// ErrNotOpen is returned when a Store is not open.
	ErrNotOpen = errors.New("store not open")

	// ErrAlreadyOpen is returned when a Store is already open.
	ErrAlreadyOpen = errors.New("store already open")

	// ErrNotLeader is returned when a node attempts to execute a leader-only
	// operation.
	ErrNotLeader = errors.New("not leader")

	// ErrNodeNotFound is returned when requested node is not found in the cluster.
	ErrNodeNotFound = errors.New("node not found")

	// ErrWaitForLeaderTimeout is returned when the Store cannot determine the leader
	// within the specified time.
	ErrWaitForLeaderTimeout = errors.New("timeout waiting for leader")

	// ErrApplyUncertain is returned when a raft command was handed to the log
	// but its outcome could not be confirmed (deadline, leadership lost). The
	// command may still commit later.
	ErrApplyUncertain = errors.New("raft apply outcome unknown")

	// ErrResourceLimit is returned when a restore input exceeds a configured
	// size limit.
	ErrResourceLimit = errors.New("restore resource limit exceeded")

	// ErrPartitionAbsent is returned by partition routing for a partition the
	// cluster does not have and is not going to form (see
	// state.Cluster.PartitionAbsent). A key routed to it names nothing, so a
	// request for it is not found rather than a cluster failure to retry.
	ErrPartitionAbsent = errors.New("the cluster does not have the partition")
)

type ZenErrorCode uint32

const (
	NoErrorCode ZenErrorCode = iota
	TechnicalErrorCode
	ClusterErrorCode
	NotFoundCode
	BadRequestCode
	ConflictCode
	MethodNotAllowedCode
	UnsupportedMediaTypeCode
	PayloadTooLargeCode
	// UnavailableCode marks a partition which cannot serve the request at the
	// moment: it is still starting, has no known leader, or the node asked for
	// it does not lead it (any more) or could not be reached. The condition
	// passes. Whether a mutation may be repeated is the operation's own
	// matter: the code does not say that nothing was written.
	UnavailableCode
	// ForbiddenCode marks a call the configuration of a node does not allow.
	ForbiddenCode
)

func (zenErrorCode ZenErrorCode) ToString() string {
	switch zenErrorCode {
	case NoErrorCode:
		return ""
	case TechnicalErrorCode:
		return "TECHNICAL_ERROR"
	case ClusterErrorCode:
		return "CLUSTER_ERROR"
	case NotFoundCode:
		return "NOT_FOUND"
	case BadRequestCode:
		return "BAD_REQUEST"
	case ConflictCode:
		return "CONFLICT"
	case MethodNotAllowedCode:
		return "METHOD_NOT_ALLOWED"
	case UnsupportedMediaTypeCode:
		return "UNSUPPORTED_MEDIA_TYPE"
	case PayloadTooLargeCode:
		return "PAYLOAD_TOO_LARGE"
	case UnavailableCode:
		return "UNAVAILABLE"
	case ForbiddenCode:
		return "FORBIDDEN"
	default:
		return "UNKNOWN_ERROR"
	}
}

type ZenError struct {
	Code ZenErrorCode
	err  error
}

func (zenError *ZenError) Error() string {
	return zenError.err.Error()
}

// Unwrap exposes the wrapped cause so errors.Is / errors.As see sentinels
// (context.Canceled, zenerr.ErrNotLeader, ...) through a ZenError.
func (zenError *ZenError) Unwrap() error {
	return zenError.err
}

func TechnicalError(err error) *ZenError {
	return &ZenError{TechnicalErrorCode, err}
}

func ClusterError(err error) *ZenError {
	return &ZenError{ClusterErrorCode, err}
}

func NotFound(err error) *ZenError {
	return &ZenError{NotFoundCode, err}
}

func BadRequest(err error) *ZenError {
	return &ZenError{BadRequestCode, err}
}

func Conflict(err error) *ZenError {
	return &ZenError{ConflictCode, err}
}

// Unavailable marks a transient failure to serve a partition, see
// UnavailableCode.
func Unavailable(err error) *ZenError {
	return &ZenError{UnavailableCode, err}
}

// PayloadTooLarge marks a request body beyond the configured limit.
func PayloadTooLarge(err error) *ZenError {
	return &ZenError{PayloadTooLargeCode, err}
}

// Forbidden marks a call the configuration of a node does not allow, see
// ForbiddenCode.
func Forbidden(err error) *ZenError {
	return &ZenError{ForbiddenCode, err}
}

// IsUnavailable reports whether err (or any error it wraps) carries
// UnavailableCode.
func IsUnavailable(err error) bool {
	var zerr *ZenError
	return errors.As(err, &zerr) && zerr.Code == UnavailableCode
}

// IsOutOfReach reports whether a failed gRPC call says the node could not be
// reached or did not answer in time, rather than that it refused the call,
// failed at it or does not know it. The node may have carried the call out.
func IsOutOfReach(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}

// IsConflict reports whether err (or any error it wraps) carries ConflictCode.
func IsConflict(err error) bool {
	var zerr *ZenError
	return errors.As(err, &zerr) && zerr.Code == ConflictCode
}

// IsCanceled reports whether err stems from a cancelled call or stream, either
// as a Go context error or as a gRPC Canceled status. gRPC reports the
// cancellation of a stream's context (a peer disconnecting or a node shutting
// down) as status.Error(codes.Canceled, ...), which errors.Is(err,
// context.Canceled) does not match.
func IsCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

// IsSendToGonePeer reports whether a send on a server-side gRPC stream failed
// because its peer went away, not because of the message or this server.
// gRPC answers such a send with Canceled while the connection is still open
// (the peer cancelled the stream) and with Unavailable once the connection
// closed (the peer closed its channel, which is how a client normally shuts
// down, crashed, or the network dropped). A failure of this server's own
// making has another code: Internal for a message that does not encode,
// ResourceExhausted for one over the send limit.
//
// It is for server-side sends only. On a receive, and on the client side of a
// stream, Unavailable is a transport failure worth reporting.
func IsSendToGonePeer(err error) bool {
	return IsCanceled(err) || status.Code(err) == codes.Unavailable
}

// IsSendOverLimit reports whether a send on a server-side gRPC stream failed
// because the message is over this server's send limit. gRPC checks the limit
// before it touches the stream, so neither a peer that went away nor this
// server stopping causes the failure.
func IsSendOverLimit(err error) bool {
	return status.Code(err) == codes.ResourceExhausted
}

func Join(new error, original *ZenError) *ZenError {
	return &ZenError{original.Code, errors.Join(new, original.err)}
}

func (zenError *ZenError) ToProtoError() *proto.ErrorResult {
	return &proto.ErrorResult{
		Code:    (*uint32)(new(zenError.Code)),
		Message: new(zenError.err.Error()),
	}
}

// CloseJoin closes c and joins a close failure into *err so it is neither
// dropped nor allowed to mask the primary error. It is meant to be deferred
// in a function with a named error result:
//
//	defer zenerr.CloseJoin(f, &err, "spool file")
func CloseJoin(c io.Closer, err *error, what string) {
	if closeErr := c.Close(); closeErr != nil {
		*err = errors.Join(*err, fmt.Errorf("failed to close %s: %w", what, closeErr))
	}
}

func (zenError *ZenError) ToApiError() public.Error {
	return public.Error{
		Code:    zenError.Code.ToString(),
		Message: zenError.err.Error(),
	}
}

func ToZenError(protoError *proto.ErrorResult, err ...error) *ZenError {
	var resErr = errors.Join(err...)
	if protoError.Message != nil {
		protoErr := errors.New(protoError.GetMessage())
		if resErr != nil {
			resErr = errors.Join(resErr, protoErr)
		} else {
			resErr = protoErr
		}
	}
	code := TechnicalErrorCode
	if protoError.Code != nil {
		code = ZenErrorCode(*protoError.Code)
	}
	return &ZenError{code, resErr}
}
