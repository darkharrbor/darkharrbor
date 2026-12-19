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

func TestNNTPDiskReadaheadConfig(t *testing.T) {
	const window = "HARRBOR_NNTP_DISK_READAHEAD_MB"
	const ttl = "HARRBOR_NNTP_DISK_READAHEAD_TTL_MIN"
	t.Setenv(window, "")
	t.Setenv(ttl, "")
	cfg := defaultConfig()
	applyEnv(&cfg)
	if cfg.Cache.DiskReadaheadMB != 4096 || cfg.Cache.DiskReadaheadTTLMin != 240 {
		t.Fatalf("unexpected defaults: %d MiB, %d min", cfg.Cache.DiskReadaheadMB, cfg.Cache.DiskReadaheadTTLMin)
	}
	t.Setenv(window, "0")
	t.Setenv(ttl, "15")
	applyEnv(&cfg)
	if cfg.Cache.DiskReadaheadMB != 0 || cfg.Cache.DiskReadaheadTTLMin != 15 {
		t.Fatal("environment overrides ignored")
	}
	values := map[string]string{window: "512", ttl: "30"}
	if err := ValidateTuning(values); err != nil {
		t.Fatal(err)
	}
	applyTuning(&cfg, values)
	if cfg.Cache.DiskReadaheadMB != 512 || cfg.Cache.DiskReadaheadTTLMin != 30 {
		t.Fatal("tuning file overrides ignored")
	}
	if err := ValidateTuning(map[string]string{window: "0"}); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []map[string]string{{window: "-1"}, {ttl: "0"}, {ttl: "9223372036854775807"}, {window: "9223372036854775807"}} {
		if err := ValidateTuning(invalid); err == nil {
			t.Fatalf("accepted invalid settings %v", invalid)
		}
	}
	cfg.Cache.DiskReadaheadMB = -1
	if err := validateCacheModes(&cfg); err == nil {
		t.Fatal("accepted negative window")
	}
	cfg.Cache.DiskReadaheadMB = 512
	cfg.Cache.DiskReadaheadTTLMin = 0
	if err := validateCacheModes(&cfg); err == nil {
		t.Fatal("accepted zero TTL")
	}
}
