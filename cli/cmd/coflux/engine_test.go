package main

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
)

func TestEngineKeyFallsBackToServer(t *testing.T) {
	t.Cleanup(viper.Reset)
	viper.Reset()
	viper.SetConfigType("toml")
	err := viper.ReadConfig(strings.NewReader(`
[server]
port = 8000
project = "old"

[engine]
project = "new"
`))
	if err != nil {
		t.Fatal(err)
	}

	if got := viper.GetInt(engineKey("port")); got != 8000 {
		t.Errorf("port: got %d, want the [server] value", got)
	}
	if got := viper.GetString(engineKey("project")); got != "new" {
		t.Errorf("project: got %q, want the [engine] value", got)
	}
	if got := engineKey("data_dir"); got != "engine.data_dir" {
		t.Errorf("unset: got %q", got)
	}
}

func TestEngineKeyFallsBackToServerEnv(t *testing.T) {
	t.Cleanup(viper.Reset)
	viper.Reset()
	viper.SetEnvPrefix("COFLUX")
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.AutomaticEnv()
	t.Setenv("COFLUX_SERVER_IMAGE", "old")
	t.Setenv("COFLUX_SERVER_PROJECT", "old")
	t.Setenv("COFLUX_ENGINE_PROJECT", "new")

	if got := viper.GetString(engineKey("image")); got != "old" {
		t.Errorf("image: got %q, want the COFLUX_SERVER_IMAGE value", got)
	}
	if got := viper.GetString(engineKey("project")); got != "new" {
		t.Errorf("project: got %q, want the COFLUX_ENGINE_PROJECT value", got)
	}
}

func TestEngineSourceFallsBackToServerDownloadURL(t *testing.T) {
	useCache(t)
	t.Setenv("COFLUX_ENGINE_DOWNLOAD_URL", "")
	t.Setenv("COFLUX_SERVER_DOWNLOAD_URL", "http://example.test/old")
	if base, _, _ := engineSource("1.2.3"); base != "http://example.test/old" {
		t.Errorf("got %q", base)
	}
	t.Setenv("COFLUX_ENGINE_DOWNLOAD_URL", "http://example.test/new")
	if base, _, _ := engineSource("1.2.3"); base != "http://example.test/new" {
		t.Errorf("got %q", base)
	}
}
