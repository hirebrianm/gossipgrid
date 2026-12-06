package config

import (
	"strings"
	"testing"
	"time"
)

// Native event telemetry configuration (Milestone 6B Stage 2).
//
// These tests pin the opt-in semantics and the validation bounds of
// GOSSIPGRID_TELEMETRY_ENABLED / _CAPACITY / _RETENTION:
//   - disabled by default (unset leaves the recorder an explicit no-op and
//     the bound fields at 0, which select the telemetry package defaults);
//   - capacity/retention are only parsed and validated when enabled (a
//     malformed bound while disabled is ignored, matching the documented
//     "only meaningful when enabled" behavior);
//   - an unrecognised boolean is an error (a typo must not silently change
//     behavior);
//   - bounds: capacity 1..8192 (0 = default), retention 1m..24h (0 =
//     default), mirroring the telemetry package's own validation.

func TestLoadTelemetryDefaultsDisabled(t *testing.T) {
	cfg, err := load(env(nil))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TelemetryEnabled {
		t.Error("TelemetryEnabled = true, want false (telemetry is opt-in)")
	}
	if cfg.TelemetryCapacity != 0 {
		t.Errorf("TelemetryCapacity = %d, want 0 (unset selects the package default)", cfg.TelemetryCapacity)
	}
	if cfg.TelemetryRetention != 0 {
		t.Errorf("TelemetryRetention = %v, want 0 (unset selects the package default)", cfg.TelemetryRetention)
	}
}

func TestLoadTelemetryEnabledWithDefaults(t *testing.T) {
	cfg, err := load(env(map[string]string{
		EnvTelemetryEnabled: "true",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.TelemetryEnabled {
		t.Fatal("TelemetryEnabled = false, want true")
	}
	// 0 means "not overridden": the telemetry package defaults (1024 events,
	// 1h retention) apply downstream. The config layer does not bake them in.
	if cfg.TelemetryCapacity != 0 {
		t.Errorf("TelemetryCapacity = %d, want 0 (package default applies downstream)", cfg.TelemetryCapacity)
	}
	if cfg.TelemetryRetention != 0 {
		t.Errorf("TelemetryRetention = %v, want 0 (package default applies downstream)", cfg.TelemetryRetention)
	}
}

func TestLoadTelemetryEnabledBoolForms(t *testing.T) {
	// The accepted spellings are the project-wide parseBoolEnv set:
	// true/1/yes/on and false/0/no/off, case-insensitively.
	for _, v := range []string{"1", "true", "TRUE", "True", "yes", "ON"} {
		cfg, err := load(env(map[string]string{EnvTelemetryEnabled: v}))
		if err != nil {
			t.Fatalf("ENABLED=%q: load: %v", v, err)
		}
		if !cfg.TelemetryEnabled {
			t.Errorf("ENABLED=%q: TelemetryEnabled = false, want true", v)
		}
	}
	for _, v := range []string{"0", "false", "FALSE", "no", "off"} {
		cfg, err := load(env(map[string]string{EnvTelemetryEnabled: v}))
		if err != nil {
			t.Fatalf("ENABLED=%q: load: %v", v, err)
		}
		if cfg.TelemetryEnabled {
			t.Errorf("ENABLED=%q: TelemetryEnabled = true, want false", v)
		}
	}
}

func TestLoadTelemetryInvalidEnabledValue(t *testing.T) {
	_, err := load(env(map[string]string{EnvTelemetryEnabled: "maybe"}))
	if err == nil {
		t.Fatal("load with ENABLED=maybe: expected error, got nil")
	}
	if !strings.Contains(err.Error(), EnvTelemetryEnabled) {
		t.Errorf("error %q does not name %s", err, EnvTelemetryEnabled)
	}
}

func TestLoadTelemetryExplicitBounds(t *testing.T) {
	cfg, err := load(env(map[string]string{
		EnvTelemetryEnabled:   "true",
		EnvTelemetryCapacity:  "2048",
		EnvTelemetryRetention: "30m",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TelemetryCapacity != 2048 {
		t.Errorf("TelemetryCapacity = %d, want 2048", cfg.TelemetryCapacity)
	}
	if cfg.TelemetryRetention != 30*time.Minute {
		t.Errorf("TelemetryRetention = %v, want 30m", cfg.TelemetryRetention)
	}
}

func TestLoadTelemetryBoundariesAccepted(t *testing.T) {
	// The inclusive bounds of the validation (1..8192 capacity, 1m..24h
	// retention) must be accepted.
	if _, err := load(env(map[string]string{
		EnvTelemetryEnabled:   "true",
		EnvTelemetryCapacity:  "1",
		EnvTelemetryRetention: "1m",
	})); err != nil {
		t.Fatalf("load with capacity=1 retention=1m: %v", err)
	}
	if _, err := load(env(map[string]string{
		EnvTelemetryEnabled:   "true",
		EnvTelemetryCapacity:  "8192",
		EnvTelemetryRetention: "24h",
	})); err != nil {
		t.Fatalf("load with capacity=8192 retention=24h: %v", err)
	}
}

func TestLoadTelemetryInvalidBounds(t *testing.T) {
	cases := []struct {
		name    string
		vars    map[string]string
		wantVar string
	}{
		{
			name:    "capacity zero is valid; negative is not",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryCapacity: "-1"},
			wantVar: EnvTelemetryCapacity,
		},
		{
			name:    "capacity above maximum",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryCapacity: "8193"},
			wantVar: EnvTelemetryCapacity,
		},
		{
			// 2^32+5 wraps to 5 through an int cast on 32-bit builds; the
			// bound check must run on the parsed int64 BEFORE any narrowing,
			// so this value is rejected on every platform.
			name:    "capacity that would wrap through int on 32-bit",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryCapacity: "4294967301"},
			wantVar: EnvTelemetryCapacity,
		},
		{
			name:    "capacity non-numeric",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryCapacity: "lots"},
			wantVar: EnvTelemetryCapacity,
		},
		{
			name:    "retention below minimum",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryRetention: "30s"},
			wantVar: EnvTelemetryRetention,
		},
		{
			name:    "retention above maximum",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryRetention: "25h"},
			wantVar: EnvTelemetryRetention,
		},
		{
			name:    "retention non-duration",
			vars:    map[string]string{EnvTelemetryEnabled: "true", EnvTelemetryRetention: "soon"},
			wantVar: EnvTelemetryRetention,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := load(env(tc.vars))
			if err == nil {
				t.Fatalf("load: expected error, got nil (vars: %v)", tc.vars)
			}
			if !strings.Contains(err.Error(), tc.wantVar) {
				t.Errorf("error %q does not name %s", err, tc.wantVar)
			}
		})
	}
}

func TestLoadTelemetryBoundsIgnoredWhenDisabled(t *testing.T) {
	// Documented behavior: capacity/retention are "only meaningful when
	// enabled" — while disabled they are neither parsed nor validated, so a
	// malformed bound cannot fail startup of a telemetry-disabled deployment.
	cfg, err := load(env(map[string]string{
		EnvTelemetryEnabled:   "false",
		EnvTelemetryCapacity:  "not-a-number",
		EnvTelemetryRetention: "not-a-duration",
	}))
	if err != nil {
		t.Fatalf("load with disabled telemetry and malformed bounds: %v", err)
	}
	if cfg.TelemetryEnabled {
		t.Error("TelemetryEnabled = true, want false")
	}
	if cfg.TelemetryCapacity != 0 || cfg.TelemetryRetention != 0 {
		t.Errorf("bounds parsed while disabled: capacity=%d retention=%v, want 0/0",
			cfg.TelemetryCapacity, cfg.TelemetryRetention)
	}
}

func TestValidateTelemetryConfigUnit(t *testing.T) {
	// Direct unit coverage of the bound validation (including the "0 means
	// default" acceptance) independent of environment parsing.
	cases := []struct {
		name      string
		capacity  int
		retention time.Duration
		wantErr   bool
	}{
		{name: "zero zero", capacity: 0, retention: 0},
		{name: "min bounds", capacity: 1, retention: time.Minute},
		{name: "max bounds", capacity: 8192, retention: 24 * time.Hour},
		{name: "capacity negative", capacity: -5, wantErr: true},
		{name: "capacity too large", capacity: 8193, wantErr: true},
		{name: "retention too small", capacity: 0, retention: 59 * time.Second, wantErr: true},
		{name: "retention too large", capacity: 0, retention: 24*time.Hour + time.Second, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{TelemetryCapacity: tc.capacity, TelemetryRetention: tc.retention}
			err := validateTelemetryConfig(cfg)
			if tc.wantErr && err == nil {
				t.Errorf("validateTelemetryConfig(capacity=%d, retention=%v): expected error", tc.capacity, tc.retention)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("validateTelemetryConfig(capacity=%d, retention=%v): unexpected error: %v", tc.capacity, tc.retention, err)
			}
		})
	}
}
