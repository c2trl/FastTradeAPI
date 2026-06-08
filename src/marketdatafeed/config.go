package marketdatafeed

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configuration parsed from environment variables.
type Config struct {
	GlimpseEndpoints []string
	GlimpseUser      string
	GlimpsePass      string
	MDFEndpoints     []string
	MDFUser          string
	MDFPass          string
	NATSURL          string
	NATSStream       string
	ReconnectDelay   time.Duration
	SocketBufSize    int
	PacketBufSize    int
}

// envVar describes a single environment variable binding.
type envVar struct {
	name     string
	required bool
	defaultV string
}

var configVars = []envVar{
	{name: "GLIMPSE_ENDPOINTS", required: true},
	{name: "GLIMPSE_USER", required: true},
	{name: "GLIMPSE_PASS", required: true},
	{name: "MDF_ENDPOINTS", required: true},
	{name: "MDF_USER", required: true},
	{name: "MDF_PASS", required: true},
	{name: "NATS_URL", defaultV: "nats://localhost:4222"},
	{name: "NATS_STREAM", defaultV: "itch-marketdata"},
	{name: "RECONNECT_DELAY_MS", defaultV: "5000"},
	{name: "SOCKET_BUFFER_SIZE", defaultV: "4194304"},
	{name: "PACKET_BUFFER_SIZE", defaultV: "65536"},
}

// LoadConfig reads configuration from environment variables.
func LoadConfig() (Config, error) {
	var cfg Config
	var missing []string

	for _, v := range configVars {
		val, ok := os.LookupEnv(v.name)
		if !ok || val == "" {
			if v.required {
				missing = append(missing, v.name)
			} else {
				val = v.defaultV
			}
		}

		switch v.name {
		case "GLIMPSE_ENDPOINTS":
			cfg.GlimpseEndpoints = splitEndpoints(val)
		case "GLIMPSE_USER":
			cfg.GlimpseUser = val
		case "GLIMPSE_PASS":
			cfg.GlimpsePass = val
		case "MDF_ENDPOINTS":
			cfg.MDFEndpoints = splitEndpoints(val)
		case "MDF_USER":
			cfg.MDFUser = val
		case "MDF_PASS":
			cfg.MDFPass = val
		case "NATS_URL":
			cfg.NATSURL = val
		case "NATS_STREAM":
			cfg.NATSStream = val
		case "RECONNECT_DELAY_MS":
			n, err := strconv.Atoi(val)
			if err != nil {
				return Config{}, fmt.Errorf("invalid RECONNECT_DELAY_MS: %w", err)
			}
			cfg.ReconnectDelay = time.Duration(n) * time.Millisecond
		case "SOCKET_BUFFER_SIZE":
			n, err := strconv.Atoi(val)
			if err != nil {
				return Config{}, fmt.Errorf("invalid SOCKET_BUFFER_SIZE: %w", err)
			}
			cfg.SocketBufSize = n
		case "PACKET_BUFFER_SIZE":
			n, err := strconv.Atoi(val)
			if err != nil {
				return Config{}, fmt.Errorf("invalid PACKET_BUFFER_SIZE: %w", err)
			}
			cfg.PacketBufSize = n
		}
	}

	if len(missing) > 0 {
		return Config{}, fmt.Errorf("missing required env vars: %s", strings.Join(missing, ", "))
	}

	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 5 * time.Second
	}
	if cfg.SocketBufSize <= 0 {
		cfg.SocketBufSize = 4194304
	}
	if cfg.PacketBufSize <= 0 {
		cfg.PacketBufSize = 65536
	}
	if cfg.NATSURL == "" {
		cfg.NATSURL = "nats://localhost:4222"
	}
	if cfg.NATSStream == "" {
		cfg.NATSStream = "itch-marketdata"
	}

	return cfg, nil
}

// splitEndpoints splits a comma-separated endpoint string.
func splitEndpoints(s string) []string {
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}
