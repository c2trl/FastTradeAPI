package marketdatafeed

import (
	"os"
	"testing"
	"time"
)

func setEnv(t *testing.T, vars map[string]string) func() {
	t.Helper()
	prev := make(map[string]string)
	for k, v := range vars {
		prev[k] = os.Getenv(k)
		os.Setenv(k, v)
	}
	return func() {
		for k, v := range prev {
			if v == "" {
				os.Unsetenv(k)
			} else {
				os.Setenv(k, v)
			}
		}
	}
}

func TestLoadConfig_allRequired(t *testing.T) {
	cleanup := setEnv(t, map[string]string{
		"GLIMPSE_ENDPOINTS": "glimpse1:1234,glimpse2:1234",
		"GLIMPSE_USER":      "guser",
		"GLIMPSE_PASS":      "gpass",
		"MDF_ENDPOINTS":     "mdf1:1234",
		"MDF_USER":          "muser",
		"MDF_PASS":          "mpass",
	})
	defer cleanup()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() error: %v", err)
	}

	if len(cfg.GlimpseEndpoints) != 2 {
		t.Errorf("GlimpseEndpoints = %v, want 2 endpoints", cfg.GlimpseEndpoints)
	}
	if cfg.GlimpseUser != "guser" {
		t.Errorf("GlimpseUser = %q, want 'guser'", cfg.GlimpseUser)
	}
	if cfg.GlimpsePass != "gpass" {
		t.Errorf("GlimpsePass = %q, want 'gpass'", cfg.GlimpsePass)
	}
	if len(cfg.MDFEndpoints) != 1 {
		t.Errorf("MDFEndpoints = %v, want 1 endpoint", cfg.MDFEndpoints)
	}
	if cfg.MDFUser != "muser" {
		t.Errorf("MDFUser = %q, want 'muser'", cfg.MDFUser)
	}
	if cfg.MDFPass != "mpass" {
		t.Errorf("MDFPass = %q, want 'mpass'", cfg.MDFPass)
	}
}

func TestLoadConfig_defaults(t *testing.T) {
	cleanup := setEnv(t, map[string]string{
		"GLIMPSE_ENDPOINTS": "g:1",
		"GLIMPSE_USER":      "u",
		"GLIMPSE_PASS":      "p",
		"MDF_ENDPOINTS":     "m:1",
		"MDF_USER":          "u",
		"MDF_PASS":          "p",
	})
	defer cleanup()

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() error: %v", err)
	}

	if cfg.NATSURL != "nats://localhost:4222" {
		t.Errorf("NATSURL = %q, want default", cfg.NATSURL)
	}
	if cfg.NATSStream != "itch-marketdata" {
		t.Errorf("NATSStream = %q, want default", cfg.NATSStream)
	}
	if cfg.ReconnectDelay != 5*time.Second {
		t.Errorf("ReconnectDelay = %v, want 5s", cfg.ReconnectDelay)
	}
	if cfg.SocketBufSize != 4194304 {
		t.Errorf("SocketBufSize = %d, want 4194304", cfg.SocketBufSize)
	}
	if cfg.PacketBufSize != 65536 {
		t.Errorf("PacketBufSize = %d, want 65536", cfg.PacketBufSize)
	}
}

func TestLoadConfig_missingRequired(t *testing.T) {
	// Clear a required env var.
	cleanup := setEnv(t, map[string]string{
		"GLIMPSE_ENDPOINTS": "g:1",
		// GLIMPSE_USER is missing
		"GLIMPSE_PASS": "p",
		"MDF_ENDPOINTS": "m:1",
		"MDF_USER":      "u",
		"MDF_PASS":      "p",
	})
	os.Unsetenv("GLIMPSE_USER")
	defer cleanup()

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error for missing required env var, got nil")
	}
}

func TestLoadConfig_invalidNumeric(t *testing.T) {
	cleanup := setEnv(t, map[string]string{
		"GLIMPSE_ENDPOINTS": "g:1",
		"GLIMPSE_USER":      "u",
		"GLIMPSE_PASS":      "p",
		"MDF_ENDPOINTS":     "m:1",
		"MDF_USER":          "u",
		"MDF_PASS":          "p",
		"RECONNECT_DELAY_MS": "not-a-number",
	})
	defer cleanup()

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error for invalid numeric, got nil")
	}
}

func TestSplitEndpoints(t *testing.T) {
	tests := []struct {
		input string
		want  int
	}{
		{"a:1,b:2,c:3", 3},
		{"single:1", 1},
		{"", 0},
		{" , ", 0},
		{"a:1, ,b:2", 2},
	}
	for _, tt := range tests {
		got := splitEndpoints(tt.input)
		if len(got) != tt.want {
			t.Errorf("splitEndpoints(%q) = %d items, want %d", tt.input, len(got), tt.want)
		}
	}
}
