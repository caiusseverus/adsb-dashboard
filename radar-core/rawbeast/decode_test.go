package rawbeast

import "testing"

func TestTimestampUnwrapperPreservesWrapSemantics(t *testing.T) {
	var unwrapper TimestampUnwrapper
	if got := unwrapper.Unwrap(100); got != 0.0 {
		t.Fatalf("first unwrap=%v want 0", got)
	}
	if got := unwrapper.Unwrap(112); got != 1.0 {
		t.Fatalf("second unwrap=%v want 1", got)
	}
	wrapBase := beastTSModulus - 12
	var wrapping TimestampUnwrapper
	_ = wrapping.Unwrap(wrapBase)
	if got := wrapping.Unwrap(24); got != 0.0 {
		t.Fatalf("first wrapped unwrap=%v want 0", got)
	}
	if got := wrapping.Unwrap(60); got != 3.0 {
		t.Fatalf("second wrapped unwrap=%v want 3", got)
	}
}

func TestRawSignalToDBFSMatchesPythonSemantics(t *testing.T) {
	if got := rawSignalToDBFS(0); got != nil {
		t.Fatalf("signal 0 got %v want nil", *got)
	}
	got := rawSignalToDBFS(255)
	if got == nil || *got != 0.0 {
		t.Fatalf("signal 255 got %v want 0.0", got)
	}
	half := rawSignalToDBFS(128)
	if half == nil || *half >= 0.0 {
		t.Fatalf("signal 128 got %v want negative dBFS", half)
	}
}
