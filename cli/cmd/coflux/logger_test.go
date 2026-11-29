package main

import (
	"context"
	"log/slog"
	"testing"

	"github.com/spf13/viper"
)

func TestLoggerLevelFollowsTheSetting(t *testing.T) {
	tests := []struct {
		setting string
		want    slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"DEBUG", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"warning", slog.LevelWarn},
		{"error", slog.LevelError},
		// Anything else is taken as warn rather than refused.
		{"verbose", slog.LevelWarn},
	}
	for _, tt := range tests {
		t.Run(tt.setting, func(t *testing.T) {
			viper.Reset()
			t.Cleanup(viper.Reset)
			viper.Set("log_level", tt.setting)
			logger := getLogger()
			ctx := context.Background()
			if !logger.Enabled(ctx, tt.want) {
				t.Errorf("%s isn't logged", tt.want)
			}
			if logger.Enabled(ctx, tt.want-1) {
				t.Errorf("below %s is logged", tt.want)
			}
		})
	}
}
