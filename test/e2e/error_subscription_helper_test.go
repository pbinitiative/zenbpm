package e2e

import (
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertErrorSubscriptionState asserts the state the REST API reports for the error subscription of an element.
func assertErrorSubscriptionState(t testing.TB, processInstanceKey int64, elementID string, expectedState zenclient.EventSubscriptionState) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := app.restClient.GetProcessInstanceErrorSubscriptionsWithResponse(
			t.Context(),
			processInstanceKey,
			&zenclient.GetProcessInstanceErrorSubscriptionsParams{Size: new(int32(100))},
		)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, response.JSON200) {
			return
		}
		found := false
		for _, subscription := range response.JSON200.Items {
			if subscription.ElementId == elementID {
				found = true
				assert.Equal(collect, expectedState, subscription.State)
			}
		}
		assert.Truef(collect, found, "error subscription %s should exist", elementID)
	}, 5*time.Second, 100*time.Millisecond, "error subscription %s should reach state %s", elementID, expectedState)
}
