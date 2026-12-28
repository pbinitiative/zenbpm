package e2e

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRestApiEvaluateDecision(t *testing.T) {
	var result *zenclient.EvaluatedDRDResult
	var dmnResourceDefinition zenclient.DmnResourceDefinitionSimple
	_, err := deployDmnResourceDefinition(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn")
	assert.NoError(t, err)
	definitions, err := listDecisionDefinitions(t, &zenclient.GetDmnResourceDefinitionsParams{
		DmnResourceDefinitionId: new("example_canAutoLiquidate"),
	})
	assert.NoError(t, err)
	if len(definitions) > 0 {
		dmnResourceDefinition = definitions[0]
	}

	t.Run("evaluate decision BindingType Latest with DmnResourceDefinitionId", func(t *testing.T) {
		result, err = evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			&dmnResourceDefinition.DmnResourceDefinitionId,
			"example_canAutoLiquidateRule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 1000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"example_canAutoLiquidateRule", `{"canAutoLiquidate":true}`}})
	})

	t.Run("evaluate decision BindingType Latest without DecisionDefinitionId", func(t *testing.T) {
		result, err = evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			nil,
			"example_canAutoLiquidateRule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 1000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"example_canAutoLiquidateRule", `{"canAutoLiquidate":true}`}})
	})

	t.Run("evaluate decision BindingType VersionTag with DecisionDefinitionId", func(t *testing.T) {
		versionTag := "versionTagTest"
		result, err = evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeVersionTag,
			&dmnResourceDefinition.DmnResourceDefinitionId,
			"example_canAutoLiquidateRule",
			&versionTag,
			map[string]any{
				"claim.amountOfDamage": 1000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"example_canAutoLiquidateRule", `{"canAutoLiquidate":true}`}})
	})

}

// The first of the expected outputs is the one of the decision asked for.
func TestEvaluateDecisionOutputs(t *testing.T) {
	for _, file := range []string{
		"testdata/dmn/decision_result_shapes.dmn",
		"testdata/dmn/drd/drd_dependency_chain.dmn",
		"testdata/dmn/hit_policy/hit_policy_collect.dmn",
		"testdata/dmn/hit_policy/hit_policy_collect_sum.dmn",
		"testdata/dmn/hit_policy/hit_policy_collect_unnamed_output.dmn",
		"testdata/dmn/hit_policy/hit_policy_first_unnamed_output.dmn",
		"testdata/dmn/hit_policy/hit_policy_rule_order.dmn",
	} {
		_, err := deployDmnResourceDefinitionE2e(t, file)
		require.NoError(t, err)
	}
	_, err := deployDmnResourceDefinition(t, "multiline/literal-expression.dmn")
	require.NoError(t, err)

	for _, tt := range []struct {
		name      string
		variables map[string]any
		expected  []decisionOutput
	}{
		{
			name:      "FIRST with one unnamed output",
			variables: map[string]any{"score": 5},
			expected:  []decisionOutput{{"dmn_hit_policy_first_unnamed_output", `42`}},
		},
		{
			name:      "FIRST where no rule matches",
			variables: map[string]any{"score": 0},
			expected:  []decisionOutput{{"dmn_hit_policy_first_unnamed_output", `null`}},
		},
		{
			name:      "COLLECT with one named output",
			variables: map[string]any{"score": 2},
			expected:  []decisionOutput{{"dmn_hit_policy_collect", `[{"discount":10},{"discount":2.5}]`}},
		},
		{
			name:      "RULE ORDER with one named output",
			variables: map[string]any{"score": 5},
			expected:  []decisionOutput{{"dmn_hit_policy_rule_order", `[{"discount":20},{"discount":5},{"discount":15}]`}},
		},
		{
			name:      "COLLECT with one unnamed output",
			variables: map[string]any{"score": 5},
			expected:  []decisionOutput{{"dmn_hit_policy_collect_unnamed_output", `[10,2.5]`}},
		},
		{
			name:      "COLLECT where no rule matches",
			variables: map[string]any{"score": 0},
			expected:  []decisionOutput{{"dmn_hit_policy_collect", `[]`}},
		},
		{
			name:      "COLLECT SUM with one named output",
			variables: map[string]any{"score": 2},
			expected:  []decisionOutput{{"dmn_hit_policy_collect_sum", `{"discount":12.5}`}},
		},
		{
			name:      "COLLECT SUM with one unnamed output",
			variables: map[string]any{"score": 5},
			expected:  []decisionOutput{{"shapeTotal", `3`}},
		},
		{
			name:     "literal expression, its variable not named like the decision",
			expected: []decisionOutput{{"decLiteralExpr", `"Hello,\nWorld!"`}},
		},
		{
			name:      "context where every entry has a variable",
			variables: map[string]any{"score": 5},
			expected:  []decisionOutput{{"shapeContext", `{"points":5,"double":10}`}},
		},
		{
			name:      "context where the last entry has no variable, with a required decision",
			variables: map[string]any{"score": 5},
			expected: []decisionOutput{
				{"shapeList", `["total",3]`},
				{"shapeTotal", `3`},
			},
		},
		{
			name:      "required decisions over several levels, each with a result of another kind",
			variables: map[string]any{"score": 5},
			expected: []decisionOutput{
				{"shapeObject", `{"result":"yes","reason":"total points"}`},
				{"shapeText", `"total points"`},
				{"shapeList", `["total",3]`},
				{"shapeTotal", `3`},
			},
		},
		{
			name:      "required decisions over several levels, each with one named output",
			variables: map[string]any{"amount": 100},
			expected: []decisionOutput{
				{"drdChainApproval", `{"approval_result":"APPROVED"}`},
				{"drdChainReview", `{"review_result":"AUTO"}`},
				{"drdChainRisk", `{"risk_level":"LOW"}`},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := evaluateDecision(t, zenclient.EvaluateDecisionJSONBodyBindingTypeLatest, nil, tt.expected[0].decisionID, nil, tt.variables)
			require.NoError(t, err)
			assertDecisionOutputs(t, result, tt.expected)

			instance, err := app.restClient.GetDecisionInstanceWithResponse(t.Context(), result.DecisionInstanceKey)
			require.NoError(t, err)
			// JSON200 does not tell a null output from an absent one
			var stored map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(instance.Body, &stored))
			assert.JSONEq(t, tt.expected[0].output, string(stored["decisionOutput"]))
		})
	}
}

func TestEvaluateDecisionErrorResponses(t *testing.T) {
	t.Run("deployment bindingType returns 400 BAD_REQUEST", func(t *testing.T) {
		resp, err := app.restClient.EvaluateDecisionWithResponse(t.Context(), "any-decision-id", zenclient.EvaluateDecisionJSONRequestBody{
			BindingType: zenclient.EvaluateDecisionJSONBodyBindingTypeDeployment,
		})
		assert.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		assert.NotNil(t, resp.JSON400)
		assert.Equal(t, "BAD_REQUEST", resp.JSON400.Code)
		assert.Equal(t, "bindingType 'deployment' is not supported", resp.JSON400.Message)
	})

	t.Run("non-existing decisionId returns 404 NOT_FOUND", func(t *testing.T) {
		resp, err := app.restClient.EvaluateDecisionWithResponse(t.Context(), "non-existing-decision-id", zenclient.EvaluateDecisionJSONRequestBody{
			BindingType: zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
		})
		assert.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		assert.NotNil(t, resp.JSON404)
		assert.Equal(t, "NOT_FOUND", resp.JSON404.Code)
		assert.Contains(t, resp.JSON404.Message, "non-existing-decision-id")
	})
}

func evaluateDecision(t testing.TB, bindingType zenclient.EvaluateDecisionJSONBodyBindingType, dmnResourceDefinitionId *string, decisionId string, versionTag *string, variables map[string]any) (*zenclient.EvaluatedDRDResult, error) {
	req := zenclient.EvaluateDecisionJSONRequestBody{
		BindingType:             bindingType,
		DmnResourceDefinitionId: dmnResourceDefinitionId,
		Variables:               &variables,
		VersionTag:              versionTag,
	}
	resp, err := app.restClient.EvaluateDecisionWithResponse(t.Context(), decisionId, req)
	if err != nil {
		return nil, fmt.Errorf("failed to evaluate decision: %w", err)
	}
	if resp.JSON500 != nil {
		return nil, fmt.Errorf("failed to evaluate decision: %v", resp.JSON500)
	}
	if resp.JSON200 != nil {
		assertMatchesSchema(t, "EvaluatedDRDResult", resp.Body)
	}
	return resp.JSON200, nil
}

// decisionOutput is the output of an evaluated decision as JSON.
type decisionOutput struct {
	decisionID string
	output     string
}

// assertDecisionOutputs compares the output of every evaluated decision, in
// their order, and the output of the whole result with the first of them.
func assertDecisionOutputs(t testing.TB, result *zenclient.EvaluatedDRDResult, expected []decisionOutput) {
	t.Helper()

	// evaluateDecision returns no result for a status other than 200 and 500
	require.NotNil(t, result)
	assert.JSONEq(t, expected[0].output, marshalJSON(t, result.DecisionOutput))
	require.Len(t, result.EvaluatedDecisions, len(expected))
	for i, evaluatedDecision := range result.EvaluatedDecisions {
		assert.Equal(t, expected[i].decisionID, evaluatedDecision.DecisionId)
		assert.JSONEq(t, expected[i].output, marshalJSON(t, evaluatedDecision.DecisionOutput), evaluatedDecision.DecisionId)
	}
}

func marshalJSON(t testing.TB, value any) string {
	t.Helper()

	body, err := json.Marshal(value)
	require.NoError(t, err)
	return string(body)
}
