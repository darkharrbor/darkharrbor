package config

import (
	"reflect"
	"testing"

	"github.com/darkharrbor/darkharrbor/internal/util"
)

func TestApplyProviderSelectionReadsSealedUsenetProviders(t *testing.T) {
	cfg := defaultConfig()
	cfg.applySecrets(&SecretStore{values: map[string]util.Redacted{
		"HARRBOR_USENET_PROVIDERS": util.Redacted("torbox,newshosting"),
	}})

	applyProviderSelection(&cfg)

	want := []string{"torbox", "newshosting"}
	if !reflect.DeepEqual(cfg.Providers.UsenetProviders, want) {
		t.Fatalf("UsenetProviders = %v, want %v", cfg.Providers.UsenetProviders, want)
	}
	if !cfg.Providers.UsenetExplicit {
		t.Fatal("UsenetExplicit = false, want true")
	}
}

func TestApplyProviderSelectionAllowsExplicitNone(t *testing.T) {
	cfg := defaultConfig()
	cfg.applySecrets(&SecretStore{values: map[string]util.Redacted{
		"HARRBOR_PROVIDERS": util.Redacted("none"),
	}})

	applyProviderSelection(&cfg)

	if len(cfg.Providers.Providers) != 0 || cfg.Providers.ProvidersExplicit {
		t.Fatalf("providers = %v explicit=%v, want intentional empty selection", cfg.Providers.Providers, cfg.Providers.ProvidersExplicit)
	}
}

func TestApplyProviderSelectionHasNoImplicitProvider(t *testing.T) {
	cfg := defaultConfig()

	applyProviderSelection(&cfg)

	if len(cfg.Providers.Providers) != 0 || cfg.Providers.ProvidersExplicit {
		t.Fatalf("debrid providers = %v explicit=%v, want unselected", cfg.Providers.Providers, cfg.Providers.ProvidersExplicit)
	}
	if len(cfg.Providers.UsenetProviders) != 0 || cfg.Providers.UsenetExplicit {
		t.Fatalf("usenet providers = %v explicit=%v, want unselected", cfg.Providers.UsenetProviders, cfg.Providers.UsenetExplicit)
	}
}

func TestNewshostingBudget(t *testing.T) {
	for _, tc := range []struct {
		name, total, reserved string
		configured, want      int
		wantErr               bool
	}{
		{"disabled", "0", "0", 95, 0, false},
		{"reserve SAB", "100", "30", 95, 70, false},
		{"keep smaller configured cap", "100", "30", 32, 32, false},
		{"invalid reserve", "100", "99", 95, 0, true},
		{"missing account ceiling", "0", "30", 95, 0, true},
		{"invalid ceiling", "abc", "30", 95, 0, true},
		{"insufficient configured cap", "100", "30", 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HARRBOR_NNTP_ACCOUNT_CONNECTIONS", tc.total)
			t.Setenv("HARRBOR_NNTP_SAB_RESERVED_CONNECTIONS", tc.reserved)
			cfg := defaultConfig()
			cfg.NNTP.Connections = tc.configured
			got, err := cfg.NewshostingBudget()
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("budget = %d, err = %v, want %d, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
