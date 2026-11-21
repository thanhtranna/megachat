package config

import (
	"strings"
	"testing"
)

func cfg(env, jwt, internal string) *Config {
	c := &Config{}
	c.Service.Environment = env
	c.Service.InternalAuthToken = internal
	c.Auth.JWTSecret = jwt
	return c
}

func TestIsDevelopment(t *testing.T) {
	dev := []string{"dev", "development", "local", "test", "DEV", " dev ", "Development"}
	for _, e := range dev {
		if !cfg(e, "", "").IsDevelopment() {
			t.Errorf("IsDevelopment(%q) = false, want true", e)
		}
	}
	// Anything not an explicit dev value must be treated as non-development so
	// the system fails closed. Note typos/empties fall here on purpose.
	notDev := []string{"production", "prod", "staging", "stage", "", "devel", "prd", "preprod"}
	for _, e := range notDev {
		if cfg(e, "", "").IsDevelopment() {
			t.Errorf("IsDevelopment(%q) = true, want false", e)
		}
	}
}

func TestValidate_DevelopmentIsLax(t *testing.T) {
	// Development must boot even with empty/default secrets (local convenience).
	if err := cfg("dev", "", "").Validate(); err != nil {
		t.Fatalf("dev with empty secrets: unexpected error %v", err)
	}
	if err := cfg("dev", defaultJWTSecret, "").Validate(); err != nil {
		t.Fatalf("dev with default secret: unexpected error %v", err)
	}
}

func TestValidate_NonDevFailsClosed(t *testing.T) {
	good := strings.Repeat("s", minSecretLen)
	short := strings.Repeat("s", minSecretLen-1)

	cases := []struct {
		name            string
		env, jwt, token string
		wantErr         bool
	}{
		{"prod empty jwt", "production", "", good, true},
		{"prod default jwt", "production", defaultJWTSecret, good, true},
		{"prod short jwt", "production", short, good, true},
		{"prod empty internal token", "production", good, "", true},
		{"prod short internal token", "production", good, short, true},
		{"prod both strong", "production", good, good, false},
		// Unrecognized / misspelled env is treated as production (fail closed).
		{"typo env weak secrets", "prod", "", "", true},
		{"empty env weak secrets", "", defaultJWTSecret, "", true},
		{"staging strong secrets", "staging", good, good, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := cfg(tc.env, tc.jwt, tc.token).Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate(%q) = nil, want error", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate(%q) = %v, want nil", tc.name, err)
			}
		})
	}
}

func TestLoadDefaultsAreDevSafe(t *testing.T) {
	// With no env overrides the default ENVIRONMENT is development, so Load()
	// output must pass Validate() (local `go run ./cmd/...` keeps working).
	c := Load()
	if !c.IsDevelopment() {
		t.Fatalf("default ENVIRONMENT %q is not development", c.Service.Environment)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("default config failed validation: %v", err)
	}
}
