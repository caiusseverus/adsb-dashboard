package config

import "testing"

func TestOperationalRefinerDefaultsDisabledAndAcceptsBooleanUpdates(t *testing.T) {
	restore := SetForTest(Defaults())
	defer restore()

	if Get().OperationalRefinerEnabled {
		t.Fatal("operational refiner must default disabled")
	}
	Apply("OPERATIONAL_REFINER_ENABLED", true)
	if !Get().OperationalRefinerEnabled {
		t.Fatal("boolean config update did not enable operational refiner")
	}
	Apply("OPERATIONAL_REFINER_ENABLED", "true")
	if !Get().OperationalRefinerEnabled {
		t.Fatal("invalid non-boolean config update changed operational refiner")
	}
}
