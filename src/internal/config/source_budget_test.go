package config

import (
	"reflect"
	"testing"
)

func TestSourceDailyLimits(t *testing.T) {
	t.Setenv("HARRBOR_PROWLARR_SOURCE_DAILY_LIMITS", "19:0,25:5000")
	cfg := defaultConfig()
	applyEnv(&cfg)
	limits, err := cfg.SourceDailyLimits()
	if err != nil || !reflect.DeepEqual(limits, map[int]int{19: 0, 25: 5000}) {
		t.Fatalf("limits=%v err=%v", limits, err)
	}
	for _, input := range []string{"19:-1", "0:1", "19:", "bad", "19:5,invalid"} {
		cfg.Prowlarr.SourceDailyLimits = input
		if _, err := cfg.SourceDailyLimits(); err == nil {
			t.Errorf("accepted malformed limits %q", input)
		}
	}
}
