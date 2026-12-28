package e2e

import (
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecisionInstance(t *testing.T) {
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

	t.Run("GetDecisionInstance by key loads decision instance with correct evaluated decisions object", func(t *testing.T) {
		result, err = evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			&dmnResourceDefinition.DmnResourceDefinitionId,
			"example_canAutoLiquidateRule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 15000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"example_canAutoLiquidateRule", `{"canAutoLiquidate":true}`}})

		var decisionInstanceRes *zenclient.GetDecisionInstanceResponse
		decisionInstanceRes, err = app.restClient.GetDecisionInstanceWithResponse(t.Context(), result.DecisionInstanceKey)
		assert.NoError(t, err)
		decisionInstanceDetail := decisionInstanceRes.JSON200
		assert.Equal(t, "{\"canAutoLiquidate\":true}", (string)(*decisionInstanceDetail.DecisionOutput))
		assert.Equal(t, dmnResourceDefinition.Key, decisionInstanceDetail.DmnResourceDefinitionKey)
		assert.NotEmpty(t, decisionInstanceDetail.EvaluatedAt)
		assert.Equal(t, 1, len(decisionInstanceDetail.EvaluatedDecisions))
		evaluateDec := decisionInstanceDetail.EvaluatedDecisions[0]
		assert.Equal(t, "example_canAutoLiquidateRule", *evaluateDec.DecisionId)
		assert.Equal(t, "Decision of auto liquidation", *evaluateDec.DecisionName)
		assert.Equal(t, zenclient.EvaluatedDecisionDecisionTypeDECISIONTABLE, *evaluateDec.DecisionType)
		assert.Equal(t, 2, len(*evaluateDec.Inputs))
		inputs := *evaluateDec.Inputs
		assert.Equal(t, "claim.amountOfDamage", *inputs[0].InputExpression)
		assert.Equal(t, "Input_1", *inputs[0].InputId)
		assert.Equal(t, "Value", *inputs[0].InputName)
		assert.Equal(t, 15000.0, inputs[0].InputValue)
		assert.Equal(t, "claim.insuranceType", *inputs[1].InputExpression)
		assert.Equal(t, "InputClause_137jnlm", *inputs[1].InputId)
		assert.Equal(t, "Insurance Type", *inputs[1].InputName)
		assert.Equal(t, "MAJ", inputs[1].InputValue)
		assert.Equal(t, 1, len(*evaluateDec.MatchedRules))
		matchedRule := (*evaluateDec.MatchedRules)[0]
		assert.Equal(t, "DecisionRule_1k1p1ib", *matchedRule.RuleId)
		assert.Equal(t, 1, *matchedRule.RuleIndex)
		assert.Equal(t, 1, len(*matchedRule.EvaluatedOutputs))
		evaluatedOutput := (*matchedRule.EvaluatedOutputs)[0]
		assert.Equal(t, "Output_1", *evaluatedOutput.OutputId)
		assert.Equal(t, "canAutoLiquidate", *evaluatedOutput.OutputName)
		assert.Equal(t, true, evaluatedOutput.OutputValue)
	})
}

func TestDecisionInstances(t *testing.T) {
	var resDefId1Key int64
	var redDefId2Key int64
	t.Run("deploy dmn resource definition", func(t *testing.T) {
		_, err := deployDmnResourceDefinition(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn")
		assert.NoError(t, err)
		resDefId1Key, err = deployDmnResourceDefinitionWithNewNameAndId(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn", new("resDefName1"), new("resDefId1"))
		assert.NoError(t, err)
		redDefId2Key, err = deployDmnResourceDefinitionWithNewNameAndId(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn", new("resDefName2"), new("resDefId2"))
		assert.NoError(t, err)
		_, err = deployDmnResourceDefinitionWithNewNameAndId(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn", new("resDefName3"), new("resDefId3"))
		assert.NoError(t, err)
	})

	t.Run("GetDecisionInstances get by DmnResourceDefinitionKey", func(t *testing.T) {
		result, err := evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			new("resDefId1"),
			"resDefId1Rule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 15000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"resDefId1Rule", `{"canAutoLiquidate":true}`}})

		var decisionInstanceRes *zenclient.GetDecisionInstancesResponse
		decisionInstanceRes, err = app.restClient.GetDecisionInstancesWithResponse(t.Context(), &zenclient.GetDecisionInstancesParams{
			DmnResourceDefinitionKey: new(resDefId1Key),
		})
		assert.NoError(t, err)
		decisionInstancePartitionPage := decisionInstanceRes.JSON200
		assert.NotEmpty(t, decisionInstancePartitionPage)
		assert.Equal(t, len(decisionInstancePartitionPage.Partitions), 1)
		assert.Equal(t, len(decisionInstancePartitionPage.Partitions[0].Items), 1)
		assert.Equal(t, decisionInstancePartitionPage.Partitions[0].Items[0].DmnResourceDefinitionKey, resDefId1Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[0].Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[0].EvaluatedAt)
	})

	t.Run("GetDecisionInstances get by DmnResourceDefinitionId, evaluatedFrom in past, evaluatedTo in future order by evaluatedAt desc ", func(t *testing.T) {
		result, err := evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			new("resDefId2"),
			"resDefId2Rule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 10000,
				"claim.insuranceType":  "MAJ",
			},
		)
		result, err = evaluateDecision(
			t,
			zenclient.EvaluateDecisionJSONBodyBindingTypeLatest,
			new("resDefId2"),
			"resDefId2Rule",
			nil,
			map[string]any{
				"claim.amountOfDamage": 25000,
				"claim.insuranceType":  "MAJ",
			},
		)
		require.NoError(t, err)
		assertDecisionOutputs(t, result, []decisionOutput{{"resDefId2Rule", `{"canAutoLiquidate":false}`}})

		past := time.Now().AddDate(0, 0, -1)
		future := time.Now().AddDate(0, 0, 1)
		var decisionInstanceRes *zenclient.GetDecisionInstancesResponse
		decisionInstanceRes, err = app.restClient.GetDecisionInstancesWithResponse(t.Context(), &zenclient.GetDecisionInstancesParams{
			DmnResourceDefinitionId: new("resDefId2"),
			EvaluatedFrom:           new(past),
			EvaluatedTo:             new(future),
			SortBy:                  new(zenclient.GetDecisionInstancesParamsSortByEvaluatedAt),
			SortOrder:               new(zenclient.GetDecisionInstancesParamsSortOrderDesc),
		})
		assert.NoError(t, err)
		decisionInstancePartitionPage := decisionInstanceRes.JSON200
		assert.NotEmpty(t, decisionInstancePartitionPage)
		assert.Equal(t, len(decisionInstancePartitionPage.Partitions), 1)
		assert.Equal(t, len(decisionInstancePartitionPage.Partitions[0].Items), 2)

		assert.Equal(t, decisionInstancePartitionPage.Partitions[0].Items[0].DmnResourceDefinitionKey, redDefId2Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[0].Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[0].EvaluatedAt)

		assert.Equal(t, decisionInstancePartitionPage.Partitions[0].Items[1].DmnResourceDefinitionKey, redDefId2Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[1].Key)
		assert.NotEmpty(t, decisionInstancePartitionPage.Partitions[0].Items[1].EvaluatedAt)

		// order by evaluatedAt desc check
		assert.True(t, decisionInstancePartitionPage.Partitions[0].Items[0].EvaluatedAt.UnixMilli() > decisionInstancePartitionPage.Partitions[0].Items[1].EvaluatedAt.UnixMilli())
	})
}

func TestDecisionInstanceLinkedToProcessInstance(t *testing.T) {
	_, err := deployDmnResourceDefinition(t, "bulk-evaluation-test/can-autoliquidate-rule.dmn")
	assert.NoError(t, err)

	definition, err := deployGetDefinition(t, "business_rule/simple-business-rule-task-local.bpmn", "SimpleDMNTest")
	assert.NoError(t, err)

	instance, err := createProcessInstance(t, &definition.Key, map[string]any{})
	assert.NoError(t, err)
	assert.NotEmpty(t, instance.Key)

	t.Run("GetDecisionInstances filtered by processInstanceKey returns 3 linked decision instances", func(t *testing.T) {
		resp, err := app.restClient.GetDecisionInstancesWithResponse(t.Context(), &zenclient.GetDecisionInstancesParams{
			ProcessInstanceKey: &instance.Key,
		})
		assert.NoError(t, err)
		assert.NotNil(t, resp.JSON200)
		assert.Equal(t, 1, len(resp.JSON200.Partitions))
		items := resp.JSON200.Partitions[0].Items
		assert.Equal(t, 3, len(items))
		for _, item := range items {
			assert.Equal(t, instance.Key, *item.ProcessInstanceKey)
			assert.NotNil(t, item.FlowElementInstanceKey)
			assert.NotEmpty(t, *item.FlowElementInstanceKey)
		}
	})
}

func TestGetDecisionInstancesErrorResponses(t *testing.T) {
	t.Run("invalid sortBy returns 400 BAD_REQUEST", func(t *testing.T) {
		resp, err := app.restClient.GetDecisionInstancesWithResponse(t.Context(), &zenclient.GetDecisionInstancesParams{
			SortBy: (*zenclient.GetDecisionInstancesParamsSortBy)(new("invalid-sort-by")),
		})
		assert.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		assert.NotNil(t, resp.JSON400)
		assert.Equal(t, "BAD_REQUEST", resp.JSON400.Code)
		assert.Contains(t, resp.JSON400.Message, `parameter "sortBy" in query has an error`)
		assert.Contains(t, resp.JSON400.Message, "value is not one of the allowed values")
	})

	t.Run("invalid sortOrder returns 400 BAD_REQUEST", func(t *testing.T) {
		resp, err := app.restClient.GetDecisionInstancesWithResponse(t.Context(), &zenclient.GetDecisionInstancesParams{
			SortOrder: (*zenclient.GetDecisionInstancesParamsSortOrder)(new("invalid-sort-order")),
		})
		assert.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		assert.NotNil(t, resp.JSON400)
		assert.Equal(t, "BAD_REQUEST", resp.JSON400.Code)
		assert.Contains(t, resp.JSON400.Message, `parameter "sortOrder" in query has an error`)
		assert.Contains(t, resp.JSON400.Message, "value is not one of the allowed values")
	})
}

// TestGetDecisionInstanceErrorResponses shows a decision instance key naming a
// partition the cluster does not have and one naming no instance of an
// existing partition are both not found.
func TestGetDecisionInstanceErrorResponses(t *testing.T) {
	t.Run("key with non-existing partition returns 404 NOT_FOUND", func(t *testing.T) {
		// key -1 encodes partition 1023 which the test environment does not
		// have, so it can never name a decision instance: not found, not a
		// cluster error to retry
		var nonExistingPartitionKey int64 = -1
		resp, err := app.restClient.GetDecisionInstanceWithResponse(t.Context(), nonExistingPartitionKey)
		require.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		require.NotNil(t, resp.JSON404, "body: %s", string(resp.Body))
		assert.Equal(t, "NOT_FOUND", resp.JSON404.Code)
		assert.Contains(t, resp.JSON404.Message, "partition 1023")
	})

	t.Run("valid partition key but non-existing instance returns 404 NOT_FOUND", func(t *testing.T) {
		// key with partition ID 1 (exists in test env) but non-existing sequence → DB returns not found
		// zenflake: partitionId = (key & nodeMask) >> nodeShift; key = 1 << StepBits = 1 << 12 = 4096 → partitionId = 1
		nonExistingInstanceKey := int64(1) << int64(zenflake.StepBits)
		resp, err := app.restClient.GetDecisionInstanceWithResponse(t.Context(), nonExistingInstanceKey)
		assert.NoError(t, err)
		assert.Nil(t, resp.JSON200)
		assert.NotNil(t, resp.JSON404)
		assert.Equal(t, "NOT_FOUND", resp.JSON404.Code)
		assert.Contains(t, resp.JSON404.Message, "not found")
	})
}
