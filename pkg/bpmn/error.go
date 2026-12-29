package bpmn

import (
	"errors"
	"fmt"

	"github.com/pbinitiative/zenbpm/pkg/storage"
)

type BpmnEngineError struct {
	Msg string
}

func (e *BpmnEngineError) Error() string {
	return e.Msg
}

// newEngineErrorf uses fmt.Sprintf(format, a...) to format the message
func newEngineErrorf(format string, a ...interface{}) error {
	return &BpmnEngineError{
		Msg: fmt.Sprintf(format, a...),
	}
}

// failedRead is the engine error of a read which failed, cause being what the
// storage answered. The cause is kept for errors.Is and errors.As, so that a
// caller can tell a partition which cannot serve at the moment from a failure
// nobody expected. It stays out of the message, which a requester may be
// shown: the error of a statement quotes the statement and its parameters.
func failedRead(cause error, format string, a ...interface{}) error {
	return &engineErrorWithCause{err: newEngineErrorf(format, a...), cause: cause}
}

// failedReadOfDependency is failedRead for something the requested entity
// depends on, as the process instance of a job. That it is not found says the
// data is broken, not that the request names nothing, so that cause is dropped:
// no caller is to answer "not found" for an entity which exists.
func failedReadOfDependency(cause error, format string, a ...interface{}) error {
	if errors.Is(cause, storage.ErrNotFound) {
		return newEngineErrorf(format, a...)
	}
	return failedRead(cause, format, a...)
}

type engineErrorWithCause struct {
	err   error
	cause error
}

func (e *engineErrorWithCause) Error() string {
	return e.err.Error()
}

func (e *engineErrorWithCause) Unwrap() []error {
	return []error{e.err, e.cause}
}

type BpmnEngineUnmarshallingError struct {
	Msg string
	Err error
}

func (e *BpmnEngineUnmarshallingError) Error() string {
	if len(e.Msg) > 0 {
		return e.Msg + ": " + e.Err.Error()
	}
	return e.Err.Error()
}

type ExpressionEvaluationError struct {
	Msg string
	Err error
}

func (e *ExpressionEvaluationError) Error() string {
	if e.Err != nil {
		return e.Msg + "\nerror: " + e.Err.Error()
	}
	return e.Msg
}

// TimerExpressionError tells that the FEEL expression of a timer value
// (timeDate, timeDuration, timeCycle) did not produce a timer: it failed to
// evaluate, evaluated to null, as a reference to a missing variable does, or
// evaluated to something its kind of timer cannot take. Its text becomes the
// message of the incident. It names the element, the expression and, when the
// result is a string, number or boolean, that result, which is what has to be
// corrected; it does not list the variables of the instance, and a result
// which is a context or a list is named by its kind only.
type TimerExpressionError struct {
	// Kind is the BPMN element holding the expression: timeDate, timeDuration
	// or timeCycle.
	Kind       string
	ElementId  string
	Expression string
	// Reason completes the sentence "<kind> expression <expression> of element
	// <id> ...".
	Reason string
	Err    error
}

func (e *TimerExpressionError) Error() string {
	message := fmt.Sprintf("%s expression %q of element %s %s", e.Kind, e.Expression, e.ElementId, e.Reason)
	if e.Err != nil {
		return message + ": " + e.Err.Error()
	}
	return message
}

func (e *TimerExpressionError) Unwrap() error {
	return e.Err
}

// isTimerExpressionError reports whether err is, or wraps, the error of a
// timer value which is a FEEL expression, as opposed to that of a literal.
func isTimerExpressionError(err error) bool {
	var expressionErr *TimerExpressionError
	return errors.As(err, &expressionErr)
}

// ErrTimerExpressionsNotChecked tells that a deployment was refused because
// its timer expressions could not be checked, which says nothing about the
// definition: the FEEL runner of the checks is still at work on an expression
// given up earlier (feel.ErrEarlierExpressionStillRunning). The same
// deployment is accepted once that work has ended, or the node is restarted,
// so a caller reports it as a state of the node, not as a bad request.
var ErrTimerExpressionsNotChecked = errors.New("the timer expressions of a deployment cannot be checked at the moment")

var InvalidStateError = fmt.Errorf("InvalidStateError")
