package bpmn

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/adhocore/gronx"
	"github.com/navsmb/datetime"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/senseyeio/duration"
)

type cycleKind int

const (
	cycleKindISO cycleKind = iota
	cycleKindCron
)

// cycleSpec is the parsed representation of a BPMN timeCycle expression.
// It supports ISO 8601 repeating intervals and Camunda-compatible cron expressions.
type cycleSpec struct {
	kind cycleKind
	// repetitions is the maximum number of fires an ISO cycle should produce.
	// A value of -1 means infinite repetitions. Cron cycles are always infinite.
	repetitions int
	// hasStart reports whether the ISO cycle expression includes/derives an explicit first occurrence.
	hasStart bool
	// start is the first occurrence time when hasStart is true.
	start time.Time
	// period is the ISO 8601 duration between occurrences.
	period duration.Duration
	// fixedPeriod is used for ISO start/end intervals, whose period is an exact wall-clock duration.
	fixedPeriod    time.Duration
	hasFixedPeriod bool
	// cronExpr is the normalized cron expression evaluated via gronx for each tick.
	// gronx natively accepts 5-, 6-, and 7-field expressions (sec? min hour dom mon dow year?)
	// and treats `?` as a synonym for `*`, so no extra preprocessing is required.
	cronExpr string
}

// parseCycle parses a BPMN timeCycle expression.
//
// Supported ISO 8601 repeating interval forms:
//
//	R[n]/<duration>
//	R[n]/<start>/<duration>
//	R[n]/<duration>/<end>
//	R[n]/<start>/<end>
//
// Supported cron expressions are delegated to gronx, which accepts common
// Camunda/Quartz-like 5-, 6-, and 7-field expressions (with `?` treated as `*`),
// including optional seconds/year fields.
func parseCycle(expr string) (cycleSpec, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return cycleSpec{}, fmt.Errorf("timeCycle expression is empty")
	}
	if strings.HasPrefix(trimmed, "R") {
		return parseISORepeatingInterval(trimmed)
	}
	return parseCronCycle(trimmed)
}

func parseISORepeatingInterval(expr string) (cycleSpec, error) {
	parts := strings.Split(expr, "/")
	if len(parts) < 2 || len(parts) > 3 {
		return cycleSpec{}, fmt.Errorf("invalid timeCycle %q: expected ISO 8601 repeating interval", expr)
	}
	if parts[0] == "" || !strings.HasPrefix(parts[0], "R") {
		return cycleSpec{}, fmt.Errorf("invalid timeCycle %q: expected ISO 8601 repeating interval starting with 'R'", expr)
	}
	repStr := strings.TrimPrefix(parts[0], "R")
	reps := -1
	if repStr != "" {
		n, err := strconv.Atoi(repStr)
		if err != nil {
			return cycleSpec{}, fmt.Errorf("invalid repetitions %q in timeCycle %q: %w", parts[0], expr, err)
		}
		if n <= 0 {
			return cycleSpec{}, fmt.Errorf("invalid repetitions %q in timeCycle %q: must be a positive integer", parts[0], expr)
		}
		reps = n
	}
	spec := cycleSpec{kind: cycleKindISO, repetitions: reps}
	interval := parts[1:]
	if len(interval) == 1 {
		d, err := duration.ParseISO8601(interval[0])
		if err != nil {
			return cycleSpec{}, fmt.Errorf("invalid period %q in timeCycle %q: %w", interval[0], expr, err)
		}
		if err := checkCyclePeriod(d, interval[0], expr); err != nil {
			return cycleSpec{}, err
		}
		spec.period = d
		return spec, nil
	}
	first, second := interval[0], interval[1]
	firstDuration, firstDurationOK := tryParseDuration(first)
	firstTime, firstTimeOK := tryParseTime(first)
	secondDuration, secondDurationOK := tryParseDuration(second)
	secondTime, secondTimeOK := tryParseTime(second)
	switch {
	case firstTimeOK && secondDurationOK:
		if err := checkCyclePeriod(secondDuration, second, expr); err != nil {
			return cycleSpec{}, err
		}
		spec.hasStart = true
		spec.start = firstTime
		spec.period = secondDuration
		return spec, nil
	case firstDurationOK && secondTimeOK:
		if err := checkCyclePeriod(firstDuration, first, expr); err != nil {
			return cycleSpec{}, err
		}
		spec.hasStart = true
		shifts := 1
		if reps > 0 {
			shifts = reps - 1
		}
		start, shifted := shiftBackTimes(secondTime, firstDuration, shifts)
		if reps > 0 {
			// Repetitions the count back left out, which have passed long
			// ago (see shiftBackTimes), are not counted: the cycle begins
			// with the first one after them.
			spec.repetitions = reps - (shifts - shifted)
		}
		spec.start = start
		spec.period = firstDuration
		return spec, nil
	case firstTimeOK && secondTimeOK:
		period := secondTime.Sub(firstTime)
		if period <= 0 {
			return cycleSpec{}, fmt.Errorf("invalid interval %q/%q in timeCycle %q: end must be after start", first, second, expr)
		}
		spec.hasStart = true
		spec.start = firstTime
		spec.fixedPeriod = period
		spec.hasFixedPeriod = true
		return spec, nil
	default:
		return cycleSpec{}, fmt.Errorf("invalid ISO 8601 repeating interval %q: expected duration, start/duration, duration/end, or start/end", expr)
	}
}

func parseCronCycle(expr string) (cycleSpec, error) {
	normalized := strings.Join(strings.Fields(expr), " ")
	if !gronx.IsValid(normalized) {
		return cycleSpec{}, fmt.Errorf("invalid timeCycle cron expression %q", expr)
	}
	return cycleSpec{kind: cycleKindCron, repetitions: -1, cronExpr: normalized}, nil
}

// maxCyclePeriodUnits bounds the years, months, weeks or days of the period of
// a cycle, so that the calendar adds them up without wrapping around.
const maxCyclePeriodUnits = 100_000_000

// checkCyclePeriod refuses a period a cycle cannot step by: one of no length,
// and one whose length does not fit into the arithmetic of the clock. The
// hours, minutes and seconds of a period are multiplied out to nanoseconds,
// and a product which wraps around is zero or negative: stepping by it would
// never get past now.
func checkCyclePeriod(period duration.Duration, value string, expr string) error {
	if isZeroDuration(period) {
		return fmt.Errorf("invalid period %q in timeCycle %q: must not be zero", value, expr)
	}
	for _, units := range []int{period.Y, period.M, period.W, period.D} {
		if units > maxCyclePeriodUnits {
			return fmt.Errorf("invalid period %q in timeCycle %q: longer than a cycle can step by", value, expr)
		}
	}
	seconds := float64(period.TH)*60*60 + float64(period.TM)*60 + float64(period.TS)
	if seconds >= float64(math.MaxInt64)/float64(time.Second) {
		return fmt.Errorf("invalid period %q in timeCycle %q: longer than a cycle can step by", value, expr)
	}
	return nil
}

func tryParseDuration(value string) (duration.Duration, bool) {
	d, err := duration.ParseISO8601(value)
	return d, err == nil
}

func tryParseTime(value string) (time.Time, bool) {
	t, err := datetime.ParseLocal(value)
	return t, err == nil
}

// shiftBack returns the inverse of duration.Duration.Shift for a positive ISO duration.
func shiftBack(t time.Time, d duration.Duration) time.Time {
	t = t.Add(-durationTimePart(d))
	return t.AddDate(-d.Y, -d.M, -(d.W*7 + d.D))
}

// maxCalendarStepsBack is how many periods of the calendar shiftBackTimes
// takes off one by one wherever they lead, as every cycle was counted back
// before there was a bound. It is far beyond the repetitions a model gives a
// cycle, and still little work. What a longer count comes to is told with the
// cycle forms in the reference of the timer events.
const maxCalendarStepsBack = 100_000

// minCountBackYear is the year before which shiftBackTimes takes no step
// back. A time.Time reaches some 292 billion years either way, and beyond
// them the calendar wraps around to a date which has nothing to do with the
// cycle. The longest period a cycle may have (see checkCyclePeriod) is little
// over 110 million years, so a step from this year on ends far within them.
const minCountBackYear int64 = -200_000_000_000

// shiftBackTimes is shiftBack applied a number of times, and how many times it
// was applied. The number comes with the cycle, as the repetitions of
// R[n]/<duration>/<end>, so the work must not grow with it without bound.
//
// A period of hours, minutes and seconds is taken off many times at once, and
// not back before the year 1: the occurrences left out have passed long ago,
// and those which follow fall where they did, as such a period is the same
// length wherever it is taken off.
//
// A period of the calendar has to be stepped by, and a step back is not undone
// by a step forward: 29 February less a year is 1 March, and stays 1 March a
// year later. Where the count back ends therefore decides when the cycle is
// due, so its first maxCalendarStepsBack steps are taken wherever they lead,
// also before the year 1, as all of them were before there was a bound. Only
// what is left of a longer count stops at the year 1, which a period of at
// least a day reaches in a bounded number of steps.
//
// The stop keeps a cycle due when it would be without it as long as the steps
// it leaves out are undone by the steps forward. Those of a period of days or
// weeks, with or without a time, always are: they lie before the year 1, where
// no time zone changes its offset, so none of them moves the hour either.
// Those of whole months or years are as well. Such a step only fails to be
// undone where it moves the day of the month (31 March less a month is 3
// March), which leaves a day every month has, so it happens once. And it
// happens early or never: a 30th or a 31st is moved by a month too short for
// it, and the months a count visits come round within 12 steps; a 29th is
// moved by a February without a leap day, and the Februaries it visits come
// round within 100 of those, as the leap years repeat after 400 years. That
// is 1200 steps at most, fewer than are taken wherever they lead. A period
// which mixes months or years with days or a time keeps moving the day, and
// such a cycle with more than maxCalendarStepsBack repetitions may be due on
// other days than an unbounded count would make it.
//
// Two more things end the count, however few steps it has taken. It does not
// go on from before minCountBackYear, which only a period of thousands of
// years reaches: the steps left out are undone as those before the year 1 are,
// the 1200 which may move the day being long taken by then. And it ends where
// a step does not lead back: a day a time zone has skipped (Samoa had no 30
// December 2011) is read as the day after it, so a day taken off the 31st
// leaves the 31st, as often as it is taken off.
func shiftBackTimes(t time.Time, d duration.Duration, times int) (time.Time, int) {
	shifted := 0
	if !hasCalendarPart(d) {
		period := durationTimePart(d)
		yearOne := time.Date(1, time.January, 1, 0, 0, 0, 0, t.Location())
		for shifted < times {
			// the periods which fit between the year 1 and t; time.Sub stops
			// at 292 years, so further from it these are a part of them
			fit := int64(t.Sub(yearOne) / period)
			if fit <= 0 {
				break
			}
			steps := min(int64(times-shifted), fit)
			t = t.Add(-time.Duration(steps) * period)
			shifted += int(steps)
		}
		return t, shifted
	}
	for shifted < times && int64(t.Year()) >= minCountBackYear {
		previous := shiftBack(t, d)
		if !previous.Before(t) {
			break
		}
		if shifted >= maxCalendarStepsBack && previous.Year() < 1 {
			break
		}
		t = previous
		shifted++
	}
	return t, shifted
}

func durationTimePart(d duration.Duration) time.Duration {
	return time.Duration(d.TH)*time.Hour + time.Duration(d.TM)*time.Minute + time.Duration(d.TS)*time.Second
}

// hasCalendarPart reports whether a duration has years, months, weeks or days,
// whose length depends on the moment they are added to.
func hasCalendarPart(d duration.Duration) bool {
	return d.Y != 0 || d.M != 0 || d.W != 0 || d.D != 0
}

func (c cycleSpec) shift(t time.Time) time.Time {
	if c.hasFixedPeriod {
		return t.Add(c.fixedPeriod)
	}
	return c.period.Shift(t)
}

// clockPeriod is the period of the cycle when it is a length of time which is
// the same wherever it is added, and false when it has years, months, weeks or
// days.
func (c cycleSpec) clockPeriod() (time.Duration, bool) {
	if c.hasFixedPeriod {
		return c.fixedPeriod, true
	}
	if hasCalendarPart(c.period) {
		return 0, false
	}
	return durationTimePart(c.period), true
}

// findCycleValue extracts and parses the timeCycle expression from a TimerEventDefinition.
func findCycleValue(timerDef bpmn20.TTimerEventDefinition) (cycleSpec, error) {
	if timerDef.TimeCycle == nil {
		return cycleSpec{}, fmt.Errorf("timerDef.TimeCycle is nil")
	}
	cycleStr := timerDef.TimeCycle.Text()
	if cycleStr == "" {
		id := "<unknown>"
		if timerDef.Id != nil {
			id = *timerDef.Id
		}
		return cycleSpec{}, newEngineErrorf("Can't find 'timeCycle' value for element with id=%s", id)
	}
	return parseCycle(cycleStr)
}

// firstCycleDueAt returns the first future occurrence without any persisted history (consumedOccurrences=0, no fallback anchor).
func (c cycleSpec) firstCycleDueAt(now time.Time) time.Time {
	due, ok := c.nextDueAt(now, 0, time.Time{})
	if !ok {
		return time.Time{}
	}
	return due
}

// nextDueAt returns the next due date strictly after now. consumedOccurrences is the number of
// occurrences already consumed or intentionally skipped. firstDueFallback is used for R[n]/duration
// cycles whose first due date is derived when the first timer is created.
func (c cycleSpec) nextDueAt(now time.Time, consumedOccurrences int, firstDueFallback time.Time) (time.Time, bool) {
	if c.kind == cycleKindCron {
		next, err := gronx.NextTickAfter(c.cronExpr, now, false)
		if err != nil || next.IsZero() {
			return time.Time{}, false
		}
		return next, true
	}
	if c.repetitions != -1 && consumedOccurrences >= c.repetitions {
		return time.Time{}, false
	}
	var due time.Time
	occurrenceIndex := consumedOccurrences
	if c.hasStart {
		due = c.start
		for i := 0; i < occurrenceIndex; i++ {
			due = c.shift(due)
		}
	} else if !firstDueFallback.IsZero() {
		due = firstDueFallback
		for i := 0; i < occurrenceIndex; i++ {
			due = c.shift(due)
		}
	} else {
		// R[n]/duration without persisted history starts relative to subscription creation.
		due = c.shift(now)
	}
	// Occurrences which have passed are skipped. How many there are comes with
	// the cycle, as its start and its period, so they are not walked one by
	// one where that can be avoided: a period of the clock is skipped by
	// division. A period of the calendar is stepped by. It is at least a day,
	// and a cycle begins no earlier than the year 1 or, when it is counted
	// back from its end, maxCalendarStepsBack periods before that (see
	// shiftBackTimes), which bounds the steps to now.
	clockPeriod, hasClockPeriod := c.clockPeriod()
	for !due.After(now) {
		steps := 1
		if hasClockPeriod {
			// time.Sub stops at 292 years: the division then covers a part of
			// the way and the loop the rest
			steps = max(1, int(now.Sub(due)/clockPeriod))
		}
		if c.repetitions != -1 {
			if steps >= c.repetitions-occurrenceIndex {
				return time.Time{}, false
			}
			occurrenceIndex += steps
		}
		next := c.shift(due)
		if hasClockPeriod {
			next = due.Add(time.Duration(steps) * clockPeriod)
		}
		if !next.After(due) {
			// a period which does not move time forward never gets past now
			return time.Time{}, false
		}
		due = next
	}
	return due, true
}

// extractTimerEventDefinition returns the sole TTimerEventDefinition from the list, if any.
//
// BPMN 2.0 technically permits multiple event definitions on a single catch event, but our
// runtime Timer model only persists ElementId — not the specific event definition that fired —
// so re-arming and renewal can't pick the right one back. To avoid silently selecting the wrong
// definition we reject ambiguous configurations up front instead of returning the first match.
func extractTimerEventDefinition(defs []bpmn20.EventDefinition) (*bpmn20.TTimerEventDefinition, error) {
	var found *bpmn20.TTimerEventDefinition
	for i := range defs {
		td, ok := defs[i].(bpmn20.TTimerEventDefinition)
		if !ok {
			continue
		}
		if found != nil {
			id := "<unknown>"
			if td.Id != nil {
				id = *td.Id
			}
			return nil, fmt.Errorf("element has multiple timer event definitions (e.g. %s); only one is supported", id)
		}
		tdCopy := td
		found = &tdCopy
	}
	return found, nil
}

func isZeroDuration(d duration.Duration) bool {
	return d.Y == 0 && d.M == 0 && d.W == 0 && d.D == 0 && d.TH == 0 && d.TM == 0 && d.TS == 0
}

// findTimerEventDefinition locates the TTimerEventDefinition for the given elementId in the
// provided process definition. It looks at top-level start events, intermediate catch events,
// boundary events, and start events of (nested) event subprocesses. Returns an error if the
// matching element carries multiple timer event definitions (see extractTimerEventDefinition).
func findTimerEventDefinition(definition *runtime.ProcessDefinition, elementId string) (*bpmn20.TTimerEventDefinition, error) {
	if definition == nil {
		return nil, nil
	}
	process := &definition.Definitions.Process
	for i := range process.StartEvents {
		se := process.StartEvents[i]
		if se.GetId() == elementId {
			td, err := extractTimerEventDefinition(se.EventDefinitions)
			if err != nil {
				return nil, fmt.Errorf("element %s: %w", elementId, err)
			}
			if td != nil {
				return td, nil
			}
		}
	}
	for i := range process.IntermediateCatchEvent {
		ice := process.IntermediateCatchEvent[i]
		if ice.GetId() == elementId {
			if td, ok := ice.EventDefinition.(bpmn20.TTimerEventDefinition); ok {
				return &td, nil
			}
		}
	}
	for i := range process.BoundaryEvent {
		be := process.BoundaryEvent[i]
		if be.GetId() == elementId {
			if td, ok := be.EventDefinition.(bpmn20.TTimerEventDefinition); ok {
				return &td, nil
			}
		}
	}
	if _, se := process.GetSubprocessAndStartEventById(elementId); se != nil {
		td, err := extractTimerEventDefinition(se.EventDefinitions)
		if err != nil {
			return nil, fmt.Errorf("element %s: %w", elementId, err)
		}
		if td != nil {
			return td, nil
		}
	}
	return nil, nil
}

// isInterruptingTimerElement reports whether the given timer should NOT be re-armed
// after firing because the element it belongs to is one-shot / interrupting.
func isInterruptingTimerElement(definition *runtime.ProcessDefinition, timer runtime.Timer) bool {
	if definition == nil {
		return false
	}
	if timer.ProcessInstanceKey == nil {
		return false
	}
	process := &definition.Definitions.Process
	if _, se := process.GetSubprocessAndStartEventById(timer.ElementId); se != nil {
		return se.IsInterrupting
	}
	for _, be := range process.BoundaryEvent {
		if be.GetId() == timer.ElementId {
			return be.CancellActivity
		}
	}
	for _, ice := range process.IntermediateCatchEvent {
		if ice.GetId() == timer.ElementId {
			return true
		}
	}
	for _, se := range process.StartEvents {
		if se.GetId() == timer.ElementId {
			return false
		}
	}
	// Safe default: an element we cannot classify is treated as one-shot so we never
	// accidentally re-arm a timer for an unknown / unsupported element.
	return true
}

type cycleTimerStats struct {
	triggeredCount int
	firstDue       time.Time
	createdExists  bool
	// resolvedCycle is the cycle the timeCycle expression of the element
	// evaluated to when the first of these timers was created; empty when the
	// cycle is a literal or no timer exists yet.
	resolvedCycle string
}

// cycleTimerStats computes the persisted view of a cycle timer's life-cycle for the given element.
//
// inFlightTriggeredTimerKey, if non-nil, identifies a timer that has been transitioned to
// TimerStateTriggered on an open (not yet flushed) batch and is therefore still reported as
// Created by the persistence layer. The stats compensate for that by counting it as Triggered
// and not as Created, so renewal logic that runs in the same batch sees a consistent view.
func (engine *Engine) cycleTimerStats(ctx context.Context, processDefinitionKey int64, processInstanceKey *int64, elementId string, inFlightTriggeredTimerKey *int64) (cycleTimerStats, error) {
	stats := cycleTimerStats{}
	accountForTimerAsTriggered := func(t runtime.Timer) {
		if stats.resolvedCycle == "" {
			stats.resolvedCycle = t.ResolvedCycle
		}
		stats.triggeredCount++
		if stats.firstDue.IsZero() || t.DueAt.Before(stats.firstDue) {
			stats.firstDue = t.DueAt
		}
	}
	triggered, err := engine.findCycleTimersByState(ctx, processDefinitionKey, processInstanceKey, elementId, runtime.TimerStateTriggered)
	if err != nil {
		return stats, fmt.Errorf("failed to load triggered timers for element %s: %w", elementId, err)
	}
	for _, t := range triggered {
		accountForTimerAsTriggered(t)
	}
	created, err := engine.findCycleTimersByState(ctx, processDefinitionKey, processInstanceKey, elementId, runtime.TimerStateCreated)
	if err != nil {
		return stats, fmt.Errorf("failed to load created timers for element %s: %w", elementId, err)
	}
	for _, t := range created {
		// The just-consumed timer is still persisted as Created (its Triggered update lives in the
		// open batch). Treat it as Triggered here so renewal sees the same view it will after flush.
		if inFlightTriggeredTimerKey != nil && t.Key == *inFlightTriggeredTimerKey {
			accountForTimerAsTriggered(t)
			continue
		}
		stats.createdExists = true
		if stats.resolvedCycle == "" {
			stats.resolvedCycle = t.ResolvedCycle
		}
		if stats.firstDue.IsZero() || t.DueAt.Before(stats.firstDue) {
			stats.firstDue = t.DueAt
		}
	}
	return stats, nil
}

func (engine *Engine) findCycleTimersByState(ctx context.Context, processDefinitionKey int64, processInstanceKey *int64, elementId string, state runtime.TimerState) ([]runtime.Timer, error) {
	if processInstanceKey != nil {
		return engine.persistence.FindProcessInstanceTimersByElement(ctx, *processInstanceKey, elementId, state)
	}
	return engine.persistence.FindProcessDefinitionTimersByElement(ctx, processDefinitionKey, elementId, state)
}

// createCycleStartTimer builds the next runtime.Timer for a timer start event whose
// timer event definition uses timeCycle. It returns nil if a Created timer already
// exists for this element (don't double-arm) or if all repetitions of a finite cycle
// have already been consumed.
//
// inFlightTriggeredTimerKey may be set during renewal to identify a timer whose Triggered
// transition lives in the open batch and is therefore still persisted as Created — see
// cycleTimerStats for details.
//
// A timeCycle which is a FEEL expression is evaluated against variables when
// the first timer of the cycle is created; every later timer takes the cycle
// the earlier ones carry (runtime.Timer.ResolvedCycle), so a renewal neither
// needs the variables nor follows a change of them. resolvedCycle is the cycle
// the expression evaluated to already, when the deployment of a process start
// event was checked (ResolvedStartTimer); with it the first timer does not
// evaluate either. Empty where there is none.
func (engine *Engine) createCycleStartTimer(
	ctx context.Context,
	processDefinitionKey int64,
	processInstanceKey *int64,
	elementId string,
	timerDef bpmn20.TTimerEventDefinition,
	inFlightTriggeredTimerKey *int64,
	variables map[string]any,
	resolvedCycle string,
) (*runtime.Timer, error) {
	stats, err := engine.cycleTimerStats(ctx, processDefinitionKey, processInstanceKey, elementId, inFlightTriggeredTimerKey)
	if err != nil {
		return nil, err
	}
	if stats.createdExists {
		return nil, nil
	}
	carried := stats.resolvedCycle
	if carried == "" {
		carried = resolvedCycle
	}
	spec, resolvedCycle, err := engine.timeCycleOf(timerDef, elementId, carried, variables)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	dueAt, ok := spec.nextDueAt(now, stats.triggeredCount, stats.firstDue)
	if !ok {
		return nil, nil
	}
	if resolvedCycle != "" && stats.triggeredCount == 0 {
		// The first timer of the cycle is refused, not left out: the cycle
		// would never fire, and a registration which returned without a timer
		// would still retire the start events of the previous version. Where
		// the expression is evaluated it was held to the years of a timer just
		// now; a cycle handed on by the check of the deployment was held to
		// them by the node which checked, in its time zone, and this one,
		// which keeps the timer and writes its moment, may be in another.
		if err := checkTimerMoment(dueAt); err != nil {
			return nil, unusableTimerResult(timerKindCycle, elementId, timerDef.TimeCycle, resolvedCycle, err)
		}
	}
	if resolvedCycle != "" && engine.endsCycleBeyondTimerYears(elementId, resolvedCycle, dueAt) {
		return nil, nil
	}
	return &runtime.Timer{
		ElementId:            elementId,
		Key:                  engine.generateKey(),
		ElementInstanceKey:   nil,
		ProcessDefinitionKey: processDefinitionKey,
		ProcessInstanceKey:   processInstanceKey,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            now,
		DueAt:                dueAt,
		Duration:             dueAt.Sub(now),
		Token:                nil,
		ResolvedCycle:        resolvedCycle,
	}, nil
}

// timeCycleOf is the cycle the timeCycle of a timer definition names, and the
// text of it which the timers of the cycle keep (runtime.Timer.ResolvedCycle):
// empty for a literal, which is read from the model each time. An expression
// is evaluated against variables unless the timers of the element carry what it
// evaluated to already (carried), which is then the cycle. The error of an
// expression is a *TimerExpressionError (see isTimerExpressionError); that of a
// literal is the parser's, for the caller to word as it did before.
func (engine *Engine) timeCycleOf(timerDef bpmn20.TTimerEventDefinition, elementId string, carried string, variables map[string]any) (cycleSpec, string, error) {
	if !timerDef.TimeCycle.IsExpression() {
		spec, err := findCycleValue(timerDef)
		return spec, "", err
	}
	if carried != "" {
		spec, err := parseCycle(carried)
		if err != nil {
			return cycleSpec{}, "", fmt.Errorf("failed to parse the cycle %q the timers of element %s carry: %w", carried, elementId, err)
		}
		return spec, carried, nil
	}
	text, spec, err := resolveTimeCycle(engine.feelRuntime.Evaluate, elementId, timerDef.TimeCycle, variables)
	return spec, text, err
}

// endsCycleBeyondTimerYears reports whether the next timer of a cycle an
// expression evaluated to would be due outside of the years a timer is due in
// (see checkTimerMoment), which ends the cycle. The first timer of such a cycle
// is refused, where the expression is evaluated and where the timer is created
// (createCycleStartTimer); a later one has no expression to fail and no token
// to raise an incident on, so the cycle is over instead.
func (engine *Engine) endsCycleBeyondTimerYears(elementId string, resolvedCycle string, dueAt time.Time) bool {
	if err := checkTimerMoment(dueAt); err == nil {
		return false
	}
	engine.logger.Warn("timer cycle ends: its next timer is due outside of the years a timer is due in",
		"element", elementId, "cycle", describeTimerResult(resolvedCycle), "dueAt", dueAt.UTC().Format(time.RFC3339))
	return true
}

// scheduleNextCycleTimer schedules the next iteration for a fired timeCycle timer on the
// open EngineBatch. It is a no-op when the timer's element is interrupting or the cycle
// has been exhausted.
func (engine *Engine) scheduleNextCycleTimer(
	ctx context.Context,
	batch *EngineBatch,
	definition *runtime.ProcessDefinition,
	triggeredTimer runtime.Timer,
) error {
	nextTimer, err := engine.buildNextCycleTimer(ctx, definition, triggeredTimer)
	if err != nil || nextTimer == nil {
		return err
	}
	return engine.persistNextCycleTimer(ctx, batch, triggeredTimer.ElementId, *nextTimer)
}

// scheduleNextBoundaryCycleTimer schedules the next iteration for a fired timeCycle boundary
// timer on the open EngineBatch. The boundary listener (and its timer definition / interrupting
// flag) is resolved by the caller, avoiding a redundant process-tree lookup by ElementId.
// It is a no-op when the boundary event is interrupting or all repetitions have been consumed.
func (engine *Engine) scheduleNextBoundaryCycleTimer(
	ctx context.Context,
	batch *EngineBatch,
	listener *bpmn20.TBoundaryEvent,
	timerDef bpmn20.TTimerEventDefinition,
	triggeredTimer runtime.Timer,
) error {
	if listener.CancellActivity || timerDef.TimeCycle == nil {
		return nil
	}
	nextTimer, err := engine.buildNextCycleTimerFromSpec(ctx, timerDef, triggeredTimer)
	if err != nil || nextTimer == nil {
		return err
	}
	return engine.persistNextCycleTimer(ctx, batch, triggeredTimer.ElementId, *nextTimer)
}

// persistNextCycleTimer saves the next cycle timer to the batch and registers it for firing.
func (engine *Engine) persistNextCycleTimer(ctx context.Context, batch *EngineBatch, elementId string, timer runtime.Timer) error {
	if err := batch.SaveTimer(ctx, timer); err != nil {
		return fmt.Errorf("failed to save next cycle timer for element %s: %w", elementId, err)
	}
	batch.AddPostFlushAction(ctx, func() {
		if timerManager := engine.currentTimerManager(); timerManager != nil {
			timerManager.registerTimer(timer)
		}
	})
	return nil
}

// buildNextCycleTimer computes the next runtime.Timer for a fired timeCycle timer.
// Returns (nil, nil) when the timer should not be re-armed (interrupting element,
// exhausted repetitions, or not a cycle timer).
//
// This variant infers the timer event definition and interrupting-ness from the process
// definition using the persisted timer's ElementId, which works for start, intermediate-catch,
// event-subprocess and (now that boundary timers persist the boundary event id) boundary timer
// events. Boundary timers prefer scheduleNextBoundaryCycleTimer because the caller already has
// the resolved listener in scope.
func (engine *Engine) buildNextCycleTimer(
	ctx context.Context,
	definition *runtime.ProcessDefinition,
	triggeredTimer runtime.Timer,
) (*runtime.Timer, error) {
	timerDef, err := findTimerEventDefinition(definition, triggeredTimer.ElementId)
	if err != nil {
		return nil, err
	}
	if timerDef == nil || timerDef.TimeCycle == nil {
		return nil, nil
	}
	if isInterruptingTimerElement(definition, triggeredTimer) {
		return nil, nil
	}
	return engine.buildNextCycleTimerFromSpec(ctx, *timerDef, triggeredTimer)
}

// buildNextCycleTimerFromSpec is the common core of cycle timer re-arming: it consults
// the persisted cycle history (via cycleTimerStats), computes the next due date according
// to the given timer event definition, and returns the next runtime.Timer to schedule.
// Returns (nil, nil) when the cycle has been exhausted.
func (engine *Engine) buildNextCycleTimerFromSpec(
	ctx context.Context,
	timerDef bpmn20.TTimerEventDefinition,
	triggeredTimer runtime.Timer,
) (*runtime.Timer, error) {
	spec, err := cycleSpecOfFiredTimer(timerDef, triggeredTimer)
	if err != nil {
		return nil, fmt.Errorf("failed to parse timeCycle for element %s: %w", triggeredTimer.ElementId, err)
	}
	stats, err := engine.cycleTimerStats(ctx, triggeredTimer.ProcessDefinitionKey, triggeredTimer.ProcessInstanceKey, triggeredTimer.ElementId, &triggeredTimer.Key)
	if err != nil {
		return nil, err
	}
	consumed := stats.triggeredCount
	firstDue := stats.firstDue
	if firstDue.IsZero() {
		firstDue = triggeredTimer.DueAt
	}
	now := time.Now()
	dueAt, ok := spec.nextDueAt(now, consumed, firstDue)
	if !ok {
		return nil, nil
	}
	if triggeredTimer.ResolvedCycle != "" && engine.endsCycleBeyondTimerYears(triggeredTimer.ElementId, triggeredTimer.ResolvedCycle, dueAt) {
		return nil, nil
	}
	return &runtime.Timer{
		ElementId:            triggeredTimer.ElementId,
		Key:                  engine.generateKey(),
		ElementInstanceKey:   triggeredTimer.ElementInstanceKey,
		ProcessDefinitionKey: triggeredTimer.ProcessDefinitionKey,
		ProcessInstanceKey:   triggeredTimer.ProcessInstanceKey,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            now,
		DueAt:                dueAt,
		Duration:             dueAt.Sub(now),
		Token:                triggeredTimer.Token,
		ResolvedCycle:        triggeredTimer.ResolvedCycle,
	}, nil
}
