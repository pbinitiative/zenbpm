package e2e

import (
	"fmt"
	"testing"
	"time"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type processTokenExpectation struct {
	elementID string
	state     bpmnruntime.TokenState
}

// getAllProcessInstanceTokens reads every execution token of a process instance, in any state, from its partition store.
func getAllProcessInstanceTokens(t testing.TB, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	t.Helper()

	partitionStore, err := app.node.GetPartitionStore(t.Context(), zenflake.GetPartitionId(processInstanceKey))
	if err != nil {
		return nil, fmt.Errorf("failed to get partition store for process instance %d: %w", processInstanceKey, err)
	}

	tokens, err := partitionStore.GetAllTokensForProcessInstance(t.Context(), processInstanceKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get tokens for process instance %d: %w", processInstanceKey, err)
	}

	return tokens, nil
}

// processTokenSnapshot formats tokens as elementID:state entries, comparable with expectedProcessTokenSnapshot.
func processTokenSnapshot(tokens []bpmnruntime.ExecutionToken) []string {
	snapshot := make([]string, 0, len(tokens))
	for _, token := range tokens {
		snapshot = append(snapshot, formatProcessToken(token.ElementId, token.State))
	}
	return snapshot
}

// expectedProcessTokenSnapshot formats expected tokens as elementID:state entries, comparable with processTokenSnapshot.
func expectedProcessTokenSnapshot(expected []processTokenExpectation) []string {
	snapshot := make([]string, 0, len(expected))
	for _, expectedToken := range expected {
		snapshot = append(snapshot, formatProcessToken(expectedToken.elementID, expectedToken.state))
	}
	return snapshot
}

func formatProcessToken(elementID string, state bpmnruntime.TokenState) string {
	return fmt.Sprintf("%s:%s", elementID, state.String())
}

// assertProcessTokensExact asserts that the execution tokens of a process instance are exactly the expected ones.
func assertProcessTokensExact(t testing.TB, processInstanceKey int64, expected []processTokenExpectation) {
	t.Helper()

	tokens, err := getAllProcessInstanceTokens(t, processInstanceKey)
	require.NoError(t, err)

	assert.ElementsMatch(t, expectedProcessTokenSnapshot(expected), processTokenSnapshot(tokens))
}

// assertProcessTokensEventuallyExact waits until the execution tokens of a process instance are exactly
// the expected ones. It is the eventual form of assertProcessTokensExact.
func assertProcessTokensEventuallyExact(t testing.TB, processInstanceKey int64, expected []processTokenExpectation) {
	t.Helper()

	expectedSnapshot := expectedProcessTokenSnapshot(expected)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		tokens, err := getAllProcessInstanceTokens(t, processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}
		assert.ElementsMatch(collect, expectedSnapshot, processTokenSnapshot(tokens))
	}, 5*time.Second, 100*time.Millisecond, "process instance %d should expose exactly the expected tokens", processInstanceKey)
}
