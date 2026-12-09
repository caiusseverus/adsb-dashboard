package main

import (
	"path/filepath"
	"testing"
)

func TestReplayDeterminism(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	first, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("first replay failed: %v", err)
	}
	second, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("second replay failed: %v", err)
	}
	diff := diffSemanticOutputs(first, second)
	if diff.MismatchedRows != 0 {
		t.Fatalf("replay not deterministic: %+v", diff)
	}
}

func TestReplayDiffDetectsIntentionalSemanticChange(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	out, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	mutated := *out
	mutated.Checkpoints = append([]semanticCheckpoint(nil), out.Checkpoints...)
	firstCheckpoint := mutated.Checkpoints[0]
	firstCheckpoint.States = append([]semanticIIDState(nil), firstCheckpoint.States...)
	firstCheckpoint.States[0].RefinedStateReason = "mutated_reason"
	mutated.Checkpoints[0] = firstCheckpoint
	diff := diffSemanticOutputs(out, &mutated)
	if diff.MismatchedRows == 0 {
		t.Fatal("expected semantic diff to detect mutated refined state reason")
	}
	if diff.FieldSummary["refined_state_reason"] == 0 {
		t.Fatalf("field summary missing refined_state_reason: %+v", diff.FieldSummary)
	}
}

func TestReplayDiffIgnoresTimingOnlyFields(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	out, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	mutated := *out
	mutated.Checkpoints = append([]semanticCheckpoint(nil), out.Checkpoints...)
	mutated.Checkpoints[0].ClockUnix += 99
	diff := diffSemanticOutputs(out, &mutated)
	if diff.MismatchedRows != 0 {
		t.Fatalf("timing-only checkpoint field should be ignored: %+v", diff)
	}
}

func TestReplayDiffNormalizesOrder(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	out, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	mutated := *out
	mutated.Checkpoints = append([]semanticCheckpoint(nil), out.Checkpoints...)
	last := mutated.Checkpoints[len(mutated.Checkpoints)-1]
	last.States = append([]semanticIIDState(nil), last.States...)
	for i, j := 0, len(last.States)-1; i < j; i, j = i+1, j-1 {
		last.States[i], last.States[j] = last.States[j], last.States[i]
	}
	mutated.Checkpoints[len(mutated.Checkpoints)-1] = last
	diff := diffSemanticOutputs(out, &mutated)
	if diff.MismatchedRows != 0 {
		t.Fatalf("state ordering should be normalized: %+v", diff)
	}
}

func TestReplayFixtureExercisesHoldoverAndRefinedPaths(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	out, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	sawHoldover := false
	sawCandidate := false
	for _, checkpoint := range out.Checkpoints {
		for _, state := range checkpoint.States {
			if state.Holdover {
				sawHoldover = true
			}
			if state.RefinedState == "CANDIDATE_OBSERVING" || state.RefinedState == "CANDIDATE_VERIFYING" || state.RefinedState == "REFINED_LOCKED" {
				sawCandidate = true
			}
		}
	}
	if !sawHoldover {
		t.Fatal("fixture did not exercise holdover state")
	}
	if !sawCandidate {
		t.Fatal("fixture did not exercise candidate/refined state")
	}
}

func TestReplayBaselineMatchesCurrentFixture(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.json")
	baseline := filepath.Join("..", "..", "testdata", "replay", "semantic_fixture.baseline.json")
	actual, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	expected, err := loadSemanticOutput(baseline)
	if err != nil {
		t.Fatalf("baseline load failed: %v", err)
	}
	diff := diffSemanticOutputs(expected, actual)
	if diff.MismatchedRows != 0 {
		t.Fatalf("baseline drifted: %+v", diff)
	}
}

func TestLiveReplayFixtureIncludesMixedProtocolInputs(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "live_semantic_fixture.json")
	loaded, err := loadReplayFixture(fixture)
	if err != nil {
		t.Fatalf("fixture load failed: %v", err)
	}
	counts := map[string]int{}
	for _, step := range loaded.Steps {
		counts[step.Kind]++
	}
	if counts["radar_event"] == 0 && counts["radar_event_batch"] == 0 {
		t.Fatal("live fixture did not include any radar events")
	}
	if counts["position_update"] == 0 {
		t.Fatal("live fixture did not include any position updates")
	}
	if counts["config_update"] == 0 {
		t.Fatal("live fixture did not include any config updates")
	}
}

func TestLiveReplayBaselineMatchesCurrentFixture(t *testing.T) {
	fixture := filepath.Join("..", "..", "testdata", "replay", "live_semantic_fixture.json")
	baseline := filepath.Join("..", "..", "testdata", "replay", "live_semantic_fixture.baseline.json")
	actual, err := runReplayFixture(fixture)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if len(actual.Emissions) == 0 {
		t.Fatal("live fixture replay did not emit any IID_STATE rows")
	}
	expected, err := loadSemanticOutput(baseline)
	if err != nil {
		t.Fatalf("baseline load failed: %v", err)
	}
	diff := diffSemanticOutputs(expected, actual)
	if diff.MismatchedRows != 0 {
		t.Fatalf("live baseline drifted: %+v", diff)
	}
}
