package main

import (
	"os"
	"strings"
)

// logLevelFromEnv returns the whatsmeow log level from WHATSAPP_LOG_LEVEL.
// INFO is the default; unknown values also fall back to INFO.
func logLevelFromEnv() string {
	switch v := strings.ToUpper(strings.TrimSpace(os.Getenv("WHATSAPP_LOG_LEVEL"))); v {
	case "DEBUG", "INFO", "WARN", "ERROR":
		return v
	default:
		return "INFO"
	}
}
