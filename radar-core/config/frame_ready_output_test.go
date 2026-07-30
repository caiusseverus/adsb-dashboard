package config

import "testing"

func TestFrameReadyOutputDefaultsEnabledAndAcceptsBooleanUpdates(t *testing.T) {
	cfg := Defaults()
	if !cfg.FrameReadyOutputEnabled {
		t.Fatal("legacy-safe default must emit FRAME_READY")
	}

	restore := SetForTest(cfg)
	defer restore()

	Apply("FRAME_READY_OUTPUT_ENABLED", false)
	if Get().FrameReadyOutputEnabled {
		t.Fatal("boolean false update did not disable FRAME_READY output")
	}
	Apply("FRAME_READY_OUTPUT_ENABLED", "false")
	if Get().FrameReadyOutputEnabled {
		t.Fatal("non-boolean update changed FRAME_READY output")
	}
	Apply("FRAME_READY_OUTPUT_ENABLED", true)
	if !Get().FrameReadyOutputEnabled {
		t.Fatal("boolean true update did not re-enable FRAME_READY output")
	}
}
