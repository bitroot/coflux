package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
)

// Every setting a command binds has to have somewhere to go in config.Config,
// as unknown keys are refused. That only shows when a config file is read, which
// the e2e tests never do.
func TestConfigFileLoadsWithEveryBoundSetting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coflux.toml")
	content := "host = \"localhost:7777\"\nworkspace = \"default\"\n\n[worker]\nconcurrency = 2\n"
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	viper.SetConfigFile(path)
	t.Cleanup(func() { viper.SetConfigFile("") })
	if err := viper.ReadInConfig(); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(); err != nil {
		t.Fatal(err)
	}
}
