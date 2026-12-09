package bpmn

import (
	"fmt"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestImportProcessDefinitionPreservesKeyAndVersion(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	// the partition holds version 2 only; version 1 was lost in a partial deployment
	v2, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT2H"), 200, 2, true)
	require.NoError(t, err)
	assert.Equal(t, int32(2), v2.Version)
	assert.Len(t, timersOf(t, store, 200), 1, "the newest version owns the timer start subscription")

	v1, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	assert.Equal(t, int64(100), v1.Key)
	assert.Equal(t, int32(1), v1.Version, "the version is copied, not assigned")

	latest, err := store.FindLatestProcessDefinitionById(ctx, "imported-process")
	require.NoError(t, err)
	assert.Equal(t, int64(200), latest.Key, "importing a historical version must not make it the latest one")
	assert.Len(t, timersOf(t, store, 200), 1, "subscriptions of the actual latest version are kept")
	assert.Empty(t, timersOf(t, store, 100), "a historical version registers no subscriptions")

	// a newer version takes the subscriptions over from the previous latest
	v3, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT3H"), 300, 3, true)
	require.NoError(t, err)
	assert.Equal(t, int32(3), v3.Version)
	assert.Empty(t, timersOf(t, store, 200))
	assert.Len(t, timersOf(t, store, 300), 1)

	// importing the same key again is a no-op
	again, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	assert.Equal(t, int64(100), again.Key)
	all, err := store.FindProcessDefinitionsById(ctx, "imported-process")
	require.NoError(t, err)
	assert.Len(t, all, 3)
}

func TestImportProcessDefinitionRefusesDivergedVersionHistories(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("diverged-process", "PT1H"), 100, 1, false)
	require.NoError(t, err)

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("diverged-process", "PT2H"), 101, 1, false)
	require.ErrorIs(t, err, storage.ErrUniqueConstraint, "another key already holds version 1")
	all, err := store.FindProcessDefinitionsById(ctx, "diverged-process")
	require.NoError(t, err)
	assert.Len(t, all, 1, "nothing is written on a conflict")

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("diverged-process", "PT2H"), 102, 0, false)
	require.Error(t, err, "a version has to be positive")

	// the key is taken by another definition: other content, or the same
	// content at another version, must not be reported as imported
	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("diverged-process", "PT2H"), 100, 1, false)
	require.ErrorIs(t, err, storage.ErrUniqueConstraint, "key 100 holds different content")
	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("diverged-process", "PT1H"), 100, 2, false)
	require.ErrorIs(t, err, storage.ErrUniqueConstraint, "key 100 holds version 1")
	stored, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	assert.Equal(t, int32(1), stored.Version, "the stored definition is untouched")
	all, err = store.FindProcessDefinitionsById(ctx, "diverged-process")
	require.NoError(t, err)
	assert.Len(t, all, 1)
}

func TestImportProcessDefinitionRetryRegistersMissingSubscriptions(t *testing.T) {
	// the definition landed but its subscriptions did not (the first import
	// failed after the save): the retried import completes the registration
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("retried-import", "PT1H"), 100, 1, false)
	require.NoError(t, err)
	require.Empty(t, timersOf(t, store, 100))

	again, err := engine.ImportProcessDefinition(ctx, timerStartXML("retried-import", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	assert.Equal(t, int64(100), again.Key)
	assert.Len(t, timersOf(t, store, 100), 1)

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("retried-import", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	assert.Len(t, timersOf(t, store, 100), 1, "a further retry registers nothing twice")
}

// An import which registers subscriptions retires those of the previous
// version with that registration: when it fails, the previous version keeps
// them; where no subscriptions are registered they go when the definition is
// stored.
func TestImportProcessDefinitionRetiresPreviousSubscriptionsWithTheRegistration(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	require.Len(t, timersOf(t, store, 100), 1)

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "no period"), 200, 2, true)
	require.Error(t, err, "the cycle of version 2 cannot be read")
	assert.Len(t, timersOf(t, store, 100), 1, "the previous version keeps its timer")
	assert.Empty(t, timersOf(t, store, 200))

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT3H"), 300, 3, true)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 100))
	assert.Len(t, timersOf(t, store, 300), 1)

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT4H"), 400, 4, false)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 300), "without a registration the previous subscriptions go with the save")
}

// A version before the previously newest one still holds subscriptions when
// the registration of that one failed. An import which registers none retires
// them as well when it stores the newest version; one of a historical version
// touches nothing.
func TestImportProcessDefinitionWithoutRegistrationRetiresEveryOlderVersion(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "no period"), 300, 3, true)
	require.Error(t, err, "the cycle of version 3 cannot be read")
	require.Len(t, timersOf(t, store, 100), 1, "version 1 keeps its timer")

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT2H"), 200, 2, false)
	require.NoError(t, err)
	assert.Len(t, timersOf(t, store, 100), 1, "a historical version retires nothing")

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-process", "PT4H"), 400, 4, false)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 100), "the timer of version 1 goes with the save of the newest version")
	for _, key := range []int64{200, 300, 400} {
		assert.Empty(t, timersOf(t, store, key))
	}
}

// A newer version which is archived holds no subscriptions: an import which
// registers none and stores the newest version which is not archived retires
// those of the older versions, as it does without the archived one.
func TestImportProcessDefinitionWithoutRegistrationRetiresOlderVersionsBelowAnArchivedOne(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("below-archived-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	_, err = engine.ImportArchivedProcessDefinition(ctx, timerStartXML("below-archived-process", "PT3H"), 300, 3, time.Now())
	require.NoError(t, err)
	require.Len(t, timersOf(t, store, 100), 1, "version 1 keeps its timer")

	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("below-archived-process", "PT2H"), 200, 2, false)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 100), "the timer of version 1 goes with the save of the newest version which is not archived")
	assert.Empty(t, timersOf(t, store, 200))
	assert.Empty(t, timersOf(t, store, 300))
}

func TestImportProcessDefinitionDoesNotRegisterSubscriptionsWhenNotAsked(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()

	def, err := engine.ImportProcessDefinition(t.Context(), timerStartXML("silent-process", "PT1H"), 100, 1, false)
	require.NoError(t, err)
	assert.Equal(t, int32(1), def.Version)
	assert.Empty(t, timersOf(t, store, 100))
}

func timerStartXML(processID string, cycle string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-end</bpmn:outgoing>
      <bpmn:timerEventDefinition><bpmn:timeCycle>R/%[2]s</bpmn:timeCycle></bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, cycle))
}

func timersOf(t *testing.T, store *inmemory.Storage, definitionKey int64) []runtime.Timer {
	t.Helper()
	timers, err := store.FindProcessDefinitionTimers(t.Context(), definitionKey, runtime.TimerStateCreated)
	require.NoError(t, err)
	return timers
}

// A definition which a partition holds archived is imported archived: it takes
// no subscriptions, and the version before keeps its own.
func TestAnArchivedProcessDefinitionIsImportedArchived(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportProcessDefinition(ctx, timerStartXML("imported-archived-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)
	archivedAt := time.UnixMilli(time.Now().UnixMilli())
	imported, err := engine.ImportArchivedProcessDefinition(ctx, timerStartXML("imported-archived-process", "PT2H"), 200, 2, archivedAt)
	require.NoError(t, err)
	require.NotNil(t, imported.ArchivedAt)

	stored, err := store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err)
	require.NotNil(t, stored.ArchivedAt)
	assert.True(t, archivedAt.Equal(*stored.ArchivedAt))
	assert.Empty(t, timersOf(t, store, 200), "an archived definition takes no subscriptions")
	assert.Len(t, timersOf(t, store, 100), 1, "the version before keeps its subscriptions")
	_, err = engine.CreateInstanceByKey(ctx, 200, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
}

// A version imported next to a newer one which is archived is the newest
// version which is not archived, and takes the definition-level subscriptions.
func TestAProcessDefinitionImportedBeforeAnArchivedOneTakesTheSubscriptions(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.ImportArchivedProcessDefinition(ctx, timerStartXML("imported-before-archived-process", "PT2H"), 200, 2, time.Now())
	require.NoError(t, err)
	_, err = engine.ImportProcessDefinition(ctx, timerStartXML("imported-before-archived-process", "PT1H"), 100, 1, true)
	require.NoError(t, err)

	latest, err := store.FindLatestProcessDefinitionById(ctx, "imported-before-archived-process")
	require.NoError(t, err)
	assert.Equal(t, int64(100), latest.Key)
	assert.Len(t, timersOf(t, store, 100), 1, "the newest version which is not archived owns the timer start subscription")
	assert.Empty(t, timersOf(t, store, 200))
}
