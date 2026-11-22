package main

import "testing"

func TestLogLevelFromEnv(t *testing.T) {
	cases := map[string]string{"": "INFO", "debug": "DEBUG", " Warn ": "WARN", "ERROR": "ERROR", "verbose": "INFO"}
	for in, want := range cases {
		t.Setenv("WHATSAPP_LOG_LEVEL", in)
		if got := logLevelFromEnv(); got != want {
			t.Errorf("WHATSAPP_LOG_LEVEL=%q: got %q, want %q", in, got, want)
		}
	}
}
