package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"runtime"
	"strings"
	"time"

	"github.com/bitroot/coflux/cli/internal/config"
	"github.com/bitroot/coflux/cli/internal/version"
	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var cfgFile string

func main() {
	if err := rootCmd.Execute(); err != nil {
		var status exitStatus
		if errors.As(err, &status) {
			os.Exit(int(status))
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// exitStatus ends the CLI with a status and nothing more said, for a command
// whose output has already said what went wrong.
type exitStatus int

func (s exitStatus) Error() string {
	return fmt.Sprintf("exit status %d", int(s))
}

var rootCmd = &cobra.Command{
	Use:   "coflux",
	Short: "CLI for the Coflux workflow engine",
	Long: `This is a CLI for the Coflux workflow engine.

It supports managing and interacting with the Coflux engine, hosting workers,
and authenticating with Studio.`,
	Version:       version.Version,
	SilenceErrors: true,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		// Silence usage after arg validation passes — arg/flag errors
		// still show usage, but runtime errors (API failures, etc.) don't.
		cmd.SilenceUsage = true
		return initConfig(cmd, args)
	},
}

func init() {
	// Global flags
	rootCmd.PersistentFlags().StringVarP(&cfgFile, "config", "c", "coflux.toml", "Path to configuration file")
	rootCmd.PersistentFlags().StringP("host", "", "", "Engine host")
	rootCmd.PersistentFlags().String("token", "", "Authentication token")
	rootCmd.PersistentFlags().StringP("team", "t", "", "Team ID for Studio authentication")
	rootCmd.PersistentFlags().StringP("workspace", "w", "", "Workspace name")
	rootCmd.PersistentFlags().String("log-level", "", "Log level (debug, info, warn, error)")
	rootCmd.PersistentFlags().StringP("output", "o", "", "Output format (json)")

	// Removed: a project is addressed by its host. Kept hidden, so that using it
	// fails with an explanation rather than as an unknown flag.
	rootCmd.PersistentFlags().String("project", "", "")
	rootCmd.PersistentFlags().MarkHidden("project")

	bindSettings()

	// Command groups
	rootCmd.AddGroup(
		&cobra.Group{ID: "core", Title: "Core Commands:"},
		&cobra.Group{ID: "auth", Title: "Auth Commands:"},
		&cobra.Group{ID: "management", Title: "Management Commands:"},
	)

	// Core commands
	workerCmd.GroupID = "core"
	submitCmd.GroupID = "core"
	runsCmd.GroupID = "core"
	setupCmd.GroupID = "core"
	engineCmd.GroupID = "core"
	rootCmd.AddCommand(workerCmd, submitCmd, runsCmd, setupCmd, engineCmd, legacyServerCmd)

	// Auth commands
	loginCmd.GroupID = "auth"
	logoutCmd.GroupID = "auth"
	rootCmd.AddCommand(loginCmd, logoutCmd)

	// Management commands
	workspacesCmd.GroupID = "management"
	manifestsCmd.GroupID = "management"
	poolsCmd.GroupID = "management"
	tokensCmd.GroupID = "management"
	assetsCmd.GroupID = "management"
	blobsCmd.GroupID = "management"
	logsCmd.GroupID = "management"
	sessionsCmd.GroupID = "management"
	queueCmd.GroupID = "management"
	inputsCmd.GroupID = "management"
	catalogCmd.GroupID = "management"
	secretsCmd.GroupID = "management"
	rootCmd.AddCommand(workspacesCmd, manifestsCmd, poolsCmd, tokensCmd, secretsCmd, assetsCmd, blobsCmd, logsCmd, sessionsCmd, queueCmd, inputsCmd, catalogCmd)
}

// bindSettings sets the settings' defaults and binds the global flags to
// them. Priority: defaults < config file < env vars < flags.
func bindSettings() {
	viper.SetDefault("host", "localhost:7777")
	viper.SetDefault("workspace", "default")
	viper.SetDefault("worker.adapter", []string{})
	viper.SetDefault("worker.concurrency", min(runtime.NumCPU()+4, 32))
	viper.SetDefault("blobs.threshold", 100)
	viper.SetDefault("logs.batch_size", 100)
	viper.SetDefault("logs.flush_interval", "500ms")
	viper.SetDefault("metrics.batch_size", 100)
	viper.SetDefault("metrics.flush_interval", "200ms")
	viper.SetDefault("log_level", "info")

	viper.BindPFlag("host", rootCmd.PersistentFlags().Lookup("host"))
	viper.BindPFlag("token", rootCmd.PersistentFlags().Lookup("token"))
	viper.BindPFlag("team", rootCmd.PersistentFlags().Lookup("team"))
	viper.BindPFlag("workspace", rootCmd.PersistentFlags().Lookup("workspace"))
	viper.BindPFlag("log_level", rootCmd.PersistentFlags().Lookup("log-level"))
	viper.BindPFlag("output", rootCmd.PersistentFlags().Lookup("output"))
}

func initConfig(cmd *cobra.Command, args []string) error {
	// Set up environment variable binding
	viper.SetEnvPrefix("COFLUX")
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.AutomaticEnv()

	// Read config file (env var overrides default, flag overrides both)
	configPath := cfgFile
	if envConfig := os.Getenv("COFLUX_CONFIG"); envConfig != "" && !cmd.Flags().Changed("config") {
		configPath = envConfig
	}
	viper.SetConfigFile(configPath)
	viper.SetConfigType("toml")

	if err := viper.ReadInConfig(); err != nil {
		// Config file not found is OK, other errors are not
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			// Only warn if the file exists but can't be read
			if _, statErr := os.Stat(cfgFile); statErr == nil {
				fmt.Fprintf(os.Stderr, "Warning: error reading config file: %v\n", err)
			}
		}
	}

	// The project used to be chosen apart from the host (sent as X-Project), but
	// tokens are bound to a host, so the project is now only ever the host's.
	// (`coflux engine --project` is a different flag, local to that command.)
	if cmd.Root().PersistentFlags().Changed("project") {
		return projectRemovedError("--project")
	}
	if viper.InConfig("project") {
		return projectRemovedError(fmt.Sprintf("'project' (in %s)", viper.ConfigFileUsed()))
	}

	return nil
}

// projectRemovedError explains that the project is now addressed by its host.
func projectRemovedError(source string) error {
	return fmt.Errorf("%s is no longer supported; address the project by its host instead "+
		"(e.g. --host myproject.localhost:7777, or 'host' in coflux.toml)", source)
}

var durationType = reflect.TypeOf(time.Duration(0))

// stringToDurationHook decodes duration settings from duration strings
// ("500ms", "2s"). A bare number is rejected rather than truncated to
// nanoseconds: before 0.13 these were written as a float of seconds, and
// silently turning `flush_interval = 0.5` into zero would be worse than
// failing.
func stringToDurationHook(from reflect.Type, to reflect.Type, data any) (any, error) {
	if to != durationType || from == durationType {
		return data, nil
	}
	if from.Kind() != reflect.String {
		return nil, fmt.Errorf("expected a duration string (e.g. \"500ms\"), got %v", data)
	}
	value, err := time.ParseDuration(data.(string))
	if err != nil {
		return nil, fmt.Errorf("invalid duration %q (expected e.g. \"500ms\")", data)
	}
	return value, nil
}

// loadConfig unmarshals viper config into a Config struct
func loadConfig() (*config.Config, error) {
	cfg := &config.Config{}
	if err := viper.Unmarshal(cfg, func(dc *mapstructure.DecoderConfig) {
		dc.ErrorUnused = true
		// Replaces viper's default StringToTimeDurationHookFunc with a
		// stricter one; the slice hook is viper's default, kept as-is.
		dc.DecodeHook = mapstructure.ComposeDecodeHookFunc(
			stringToDurationHook,
			mapstructure.StringToSliceHookFunc(","),
		)
	}); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	// Handle secure flag: env var may not unmarshal into *bool correctly,
	// so check viper directly before falling back to the host-based default.
	if cfg.Secure == nil && viper.IsSet("secure") {
		secure := viper.GetBool("secure")
		cfg.Secure = &secure
	}
	if cfg.Secure == nil {
		secure := !config.IsLocalhost(cfg.Host)
		cfg.Secure = &secure
	}

	return cfg, nil
}

// getHost returns the resolved host
func getHost() string {
	return viper.GetString("host")
}

// getWorkspace returns the resolved workspace
func getWorkspace() string {
	return viper.GetString("workspace")
}

// getTeam returns the resolved team
func getTeam() string {
	return viper.GetString("team")
}

// getToken returns the resolved token
func getToken() string {
	return viper.GetString("token")
}

// isSecure determines if HTTPS should be used
func isSecure() bool {
	if viper.IsSet("secure") {
		return viper.GetBool("secure")
	}
	return !config.IsLocalhost(getHost())
}

// getLogger creates a logger with the configured log level
func getLogger() *slog.Logger {
	levelStr := viper.GetString("log_level")
	var level slog.Level
	switch strings.ToLower(levelStr) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelWarn
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: level,
	}))
}
