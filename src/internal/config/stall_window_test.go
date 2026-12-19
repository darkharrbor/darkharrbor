package config

import (
	"strings"
	"testing"
)

func TestStreamStallWindowConfig(t *testing.T) {
	t.Run("default 3s", func(t *testing.T) {
		t.Setenv("HARRBOR_STREAM_STALL_WINDOW_SEC", "")
		cfg := defaultConfig()
		applyEnv(&cfg)
		if cfg.Cache.StallWindowSec != 3 {
			t.Fatalf("StallWindowSec = %d, want 3", cfg.Cache.StallWindowSec)
		}
	})

	t.Run("explicit zero disables", func(t *testing.T) {
		t.Setenv("HARRBOR_STREAM_STALL_WINDOW_SEC", "0")
		cfg := defaultConfig()
		applyEnv(&cfg)
		if cfg.Cache.StallWindowSec != 0 {
			t.Fatalf("StallWindowSec = %d, want 0", cfg.Cache.StallWindowSec)
		}
	})

	t.Run("explicit positive", func(t *testing.T) {
		t.Setenv("HARRBOR_STREAM_STALL_WINDOW_SEC", "7")
		cfg := defaultConfig()
		applyEnv(&cfg)
		if cfg.Cache.StallWindowSec != 7 {
			t.Fatalf("StallWindowSec = %d, want 7", cfg.Cache.StallWindowSec)
		}
	})

	t.Run("negative rejected by Validate", func(t *testing.T) {
		cfg := defaultConfig()
		cfg.Server.StreamSecret = strings.Repeat("s", 32)
		cfg.Cache.StallWindowSec = -1
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected Validate error for negative StallWindowSec")
		}
	})

	t.Run("tuning allowlist accepts zero and positive, rejects negative", func(t *testing.T) {
		if err := ValidateTuning(map[string]string{"HARRBOR_STREAM_STALL_WINDOW_SEC": "0"}); err != nil {
			t.Fatalf("ValidateTuning(0) unexpected error: %v", err)
		}
		if err := ValidateTuning(map[string]string{"HARRBOR_STREAM_STALL_WINDOW_SEC": "5"}); err != nil {
			t.Fatalf("ValidateTuning(5) unexpected error: %v", err)
		}
		if err := ValidateTuning(map[string]string{"HARRBOR_STREAM_STALL_WINDOW_SEC": "-1"}); err == nil {
			t.Fatal("ValidateTuning(-1) expected error")
		}
		cfg := defaultConfig()
		applyTuning(&cfg, map[string]string{"HARRBOR_STREAM_STALL_WINDOW_SEC": "9"})
		if cfg.Cache.StallWindowSec != 9 {
			t.Fatalf("applyTuning StallWindowSec = %d, want 9", cfg.Cache.StallWindowSec)
		}
	})
}
