package rest

import (
	"encoding/json"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The output of an evaluated decision is answered without the decision id the
// partition puts around it, and every JSON value is valid against the published
// contract, both for the decision and for the result as a whole.
func TestEvaluatedDecisionOutput(t *testing.T) {
	spec, err := public.GetSpec()
	require.NoError(t, err)
	schema := spec.Components.Schemas["EvaluatedDRDResult"].Value

	for name, tt := range map[string]struct {
		sent     string
		expected string
	}{
		"object":                  {`{"d1":{"size":"big"}}`, `{"size":"big"}`},
		"object with the id":      {`{"d1":{"d1":1}}`, `{"d1":1}`},
		"list":                    {`{"d1":[{"size":"big"},{"size":"some"}]}`, `[{"size":"big"},{"size":"some"}]`},
		"empty list":              {`{"d1":[]}`, `[]`},
		"string":                  {`{"d1":"x"}`, `"x"`},
		"number":                  {`{"d1":3}`, `3`},
		"false":                   {`{"d1":false}`, `false`},
		"null":                    {`{"d1":null}`, `null`},
		"decision without result": {`null`, `null`},
	} {
		t.Run(name, func(t *testing.T) {
			result, err := toEvaluatedDRDResult(&proto.EvaluatedDRDResult{
				DecisionOutput: []byte(tt.expected),
				EvaluatedDecisions: []*proto.EvaluatedDecisionResult{{
					DecisionId:      new("d1"),
					DecisionOutput:  []byte(tt.sent),
					EvaluatedInputs: []*proto.EvaluatedInput{{InputValue: []byte(tt.expected)}},
				}},
			})
			require.NoError(t, err)

			output, err := json.Marshal(result.EvaluatedDecisions[0].DecisionOutput)
			require.NoError(t, err)
			assert.JSONEq(t, tt.expected, string(output))

			body, err := json.Marshal(result)
			require.NoError(t, err)
			var value any
			require.NoError(t, json.Unmarshal(body, &value))
			assert.NoError(t, schema.VisitJSON(value))
		})
	}

	for name, sent := range map[string]string{
		"other id":   `{"d2":1}`,
		"no entries": `{}`,
		"not keyed":  `"x"`,
		"nothing":    ``,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := toEvaluatedDRDResult(&proto.EvaluatedDRDResult{
				DecisionOutput: []byte(`null`),
				EvaluatedDecisions: []*proto.EvaluatedDecisionResult{{
					DecisionId:     new("d1"),
					DecisionOutput: []byte(sent),
				}},
			})
			assert.ErrorContains(t, err, "d1")
		})
	}
}

// A required decision has its own output, not the one of the decision asked for.
func TestEvaluatedDecisionsKeepTheirOwnOutput(t *testing.T) {
	result, err := toEvaluatedDRDResult(&proto.EvaluatedDRDResult{
		DecisionOutput: []byte(`{"result":"yes"}`),
		EvaluatedDecisions: []*proto.EvaluatedDecisionResult{
			{DecisionId: new("top"), DecisionOutput: []byte(`{"top":{"result":"yes"}}`)},
			{DecisionId: new("base"), DecisionOutput: []byte(`{"base":"big"}`)},
		},
	})
	require.NoError(t, err)

	assert.Equal(t, map[string]any{"result": "yes"}, result.DecisionOutput)
	require.Len(t, result.EvaluatedDecisions, 2)
	assert.Equal(t, map[string]any{"result": "yes"}, result.EvaluatedDecisions[0].DecisionOutput)
	assert.Equal(t, "big", result.EvaluatedDecisions[1].DecisionOutput)
}
