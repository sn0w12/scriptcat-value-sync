package config

import "testing"

func TestLoad(t *testing.T) {
	env := map[string]string{}
	getenv := func(key string) string { return env[key] }

	if _, err := Load(getenv); err == nil {
		t.Fatal("expected missing SYNC_TOKEN to fail")
	}

	env["SYNC_TOKEN"] = "  token-123  "
	cfg, err := Load(getenv)
	if err != nil {
		t.Fatalf("Load defaults: %v", err)
	}
	if cfg.Token != "token-123" || cfg.Addr != ":8080" || cfg.DBPath != "./data/value-sync.db" || cfg.PollIntervalMS != 55000 || cfg.LocalWatchIntervalMS != 500 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	env["ADDR"] = "127.0.0.1:9000"
	env["DB_PATH"] = "/tmp/custom.db"
	env["PUBLIC_URL"] = "https://sync.example.com/"
	env["POLL_INTERVAL_MS"] = "7000"
	env["LOCAL_WATCH_INTERVAL_MS"] = "250"
	cfg, err = Load(getenv)
	if err != nil {
		t.Fatalf("Load custom: %v", err)
	}
	if cfg.Addr != "127.0.0.1:9000" || cfg.DBPath != "/tmp/custom.db" || cfg.PublicURL != "https://sync.example.com" || cfg.PollIntervalMS != 7000 || cfg.LocalWatchIntervalMS != 250 {
		t.Fatalf("unexpected custom config: %+v", cfg)
	}

	invalid := []map[string]string{
		{"SYNC_TOKEN": "x", "PUBLIC_URL": "ftp://example.com"},
		{"SYNC_TOKEN": "x", "PUBLIC_URL": "https://example.com/base"},
		{"SYNC_TOKEN": "x", "PUBLIC_URL": "https://user:pass@example.com"},
		{"SYNC_TOKEN": "x", "POLL_INTERVAL_MS": "999"},
		{"SYNC_TOKEN": "x", "POLL_INTERVAL_MS": "abc"},
		{"SYNC_TOKEN": "x", "LOCAL_WATCH_INTERVAL_MS": "50"},
	}
	for _, values := range invalid {
		if _, err := Load(func(key string) string { return values[key] }); err == nil {
			t.Fatalf("expected invalid config %v to fail", values)
		}
	}
}
