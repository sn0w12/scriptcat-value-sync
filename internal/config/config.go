package config

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

type Config struct {
	Addr                 string
	DBPath               string
	Token                string
	PublicURL            string
	PollIntervalMS       int
	LocalWatchIntervalMS int
}

func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		Addr:                 strings.TrimSpace(getenv("ADDR")),
		DBPath:               strings.TrimSpace(getenv("DB_PATH")),
		Token:                strings.TrimSpace(getenv("SYNC_TOKEN")),
		PublicURL:            strings.TrimSpace(getenv("PUBLIC_URL")),
		PollIntervalMS:       55000,
		LocalWatchIntervalMS: 500,
	}
	if cfg.Addr == "" {
		cfg.Addr = ":8080"
	}
	if cfg.DBPath == "" {
		cfg.DBPath = "./data/value-sync.db"
	}
	if cfg.Token == "" {
		return cfg, errors.New("SYNC_TOKEN is required")
	}
	publicURL, err := normalizePublicURL(cfg.PublicURL)
	if err != nil {
		return cfg, fmt.Errorf("PUBLIC_URL: %w", err)
	}
	cfg.PublicURL = publicURL
	if cfg.PollIntervalMS, err = parseEnvMillis(getenv, "POLL_INTERVAL_MS", cfg.PollIntervalMS, 1000, 3600000); err != nil {
		return cfg, err
	}
	if cfg.LocalWatchIntervalMS, err = parseEnvMillis(getenv, "LOCAL_WATCH_INTERVAL_MS", cfg.LocalWatchIntervalMS, 100, 60000); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func normalizePublicURL(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", errors.New("scheme must be http or https")
	}
	if parsed.Host == "" {
		return "", errors.New("host is required")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("must not include credentials, query, or fragment")
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return "", errors.New("must be an origin without a path")
	}
	return parsed.Scheme + "://" + parsed.Host, nil
}

func parseEnvMillis(getenv func(string) string, name string, def, min, max int) (int, error) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return def, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < min || value > max {
		return 0, fmt.Errorf("%s must be an integer between %d and %d", name, min, max)
	}
	return value, nil
}
