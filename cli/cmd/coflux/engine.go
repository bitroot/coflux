package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/bitroot/coflux/cli/internal/version"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

// engineCmd starts a local engine. `coflux server`, its old name, is
// kept for now as a hidden alias that warns.
var (
	engineCmd       = newEngineCmd("engine")
	legacyServerCmd = newEngineCmd("server")
)

func newEngineCmd(use string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   use,
		Short: "Start a local Coflux engine",
		Args:  noArgs,
		Long: `Start a local Coflux engine.

This is useful for running the engine in a development environment. The engine runs as
a process of its own: it's downloaded the first time, to match this version of the CLI,
and then kept. Workers launched by the process launcher run on this machine. With
--docker (or --image), it runs in Docker instead, which must be installed and running.

Engine options can be set via flags, the [engine] section in coflux.toml, or
COFLUX_ENGINE_* environment variables.

Examples:
  coflux engine
  coflux engine --no-auth --project myproject
  coflux engine --docker --no-auth
  coflux engine --super-token mytoken --public-host %.localhost:7777`,
		PreRunE: bindEngineFlags,
		RunE:    runEngine,
	}

	flags := cmd.Flags()
	flags.IntP("port", "p", 0, "Port to run the engine on (default 7777)")
	flags.StringP("data-dir", "d", "", "Directory to store data (default ./data)")
	flags.Bool("docker", false, "Run the engine in Docker")
	flags.String("image", "", "Docker image to run (implies --docker)")
	flags.String("binary", "", "Engine executable to run, instead of the one downloaded")
	flags.String("project", "", "Restrict the engine to a single project")
	flags.String("public-host", "", "Public-facing host (use % prefix for subdomain routing)")
	flags.Bool("no-auth", false, "Disable authentication")
	flags.String("super-token", "", "Super token (will be hashed)")
	flags.String("super-token-hash", "", "Pre-hashed super token (SHA-256 hex)")
	flags.String("secret", "", "Engine secret, for signing tokens and encrypting secrets")
	flags.StringSlice("team", nil, "Team IDs allowed for Studio auth")
	flags.StringSlice("launcher", nil, "Allowed launcher types (docker, process, kubernetes, ecs, lambda)")
	flags.String("studio-url", "", "Studio URL")
	flags.StringSlice("allow-origin", nil, "Allowed CORS origins")

	flags.MarkHidden("studio-url")
	flags.MarkHidden("allow-origin")

	cmd.MarkFlagsMutuallyExclusive("super-token", "super-token-hash")
	cmd.MarkFlagsMutuallyExclusive("docker", "binary")
	cmd.MarkFlagsMutuallyExclusive("image", "binary")

	if use == "server" {
		cmd.Hidden = true
		cmd.Short = "Deprecated: use 'coflux engine'"
		cmd.SetHelpFunc(func(c *cobra.Command, args []string) {
			warnServerCommand()
			c.Parent().HelpFunc()(c, args)
		})
	}
	return cmd
}

func warnServerCommand() {
	fmt.Fprintln(os.Stderr, "warning: 'coflux server' is deprecated; use 'coflux engine'")
}

// engineFlagKeys maps the command's flags to viper keys under engine.*.
// Note: viper keys use plural forms (e.g., studio_teams) to match config file
// keys and COFLUX_ENGINE_* environment variables, while CLI flags use singular
// forms (e.g., --team).
var engineFlagKeys = map[string]string{
	"port":         "port",
	"data-dir":     "data_dir",
	"docker":       "docker",
	"image":        "image",
	"binary":       "binary",
	"project":      "project",
	"public-host":  "public_host",
	"secret":       "secret",
	"team":         "studio_teams",
	"launcher":     "launcher_types",
	"studio-url":   "studio_url",
	"allow-origin": "allow_origins",
}

// engineSettingKeys are all the keys of the [engine] section, for finding
// settings still given under their deprecated names.
var engineSettingKeys = []string{
	"port", "data_dir", "docker", "image", "binary", "project", "public_host",
	"auth", "super_token", "super_token_hash", "secret", "studio_teams",
	"studio_url", "allow_origins", "launcher_types",
}

// bindEngineFlags binds the flags of whichever command is running (`engine`, or
// the deprecated `server`) to viper. It's done here rather than in init, since
// a viper key can only be bound to one flag.
func bindEngineFlags(cmd *cobra.Command, args []string) error {
	if cmd.Name() == "server" {
		warnServerCommand()
	}
	for flag, key := range engineFlagKeys {
		if err := viper.BindPFlag("engine."+key, cmd.Flags().Lookup(flag)); err != nil {
			return err
		}
	}
	warnDeprecatedEngineSettings()
	return nil
}

// warnDeprecatedEngineSettings warns about settings given under their old names:
// the [server] section, and COFLUX_SERVER_* variables. They're
// still used, unless the new name is set too.
func warnDeprecatedEngineSettings() {
	if viper.InConfig("server") {
		fmt.Fprintf(os.Stderr, "warning: the [server] section in %s is deprecated; rename it to [engine]\n", viper.ConfigFileUsed())
	}
	for _, key := range engineSettingKeys {
		name := "COFLUX_SERVER_" + strings.ToUpper(key)
		if os.Getenv(name) != "" {
			fmt.Fprintf(os.Stderr, "warning: %s is deprecated; use COFLUX_ENGINE_%s\n", name, strings.ToUpper(key))
		}
	}
}

// engineKey returns the viper key for an engine setting: engine.<key>, unless
// it's only set under the deprecated server.<key>.
func engineKey(key string) string {
	if !viper.IsSet("engine."+key) && viper.IsSet("server."+key) {
		return "server." + key
	}
	return "engine." + key
}

// getDefaultImage returns the default Docker image name.
// Uses the API version (e.g., "0.9") as the tag, so patch releases
// are pulled automatically. Users can pin to an exact version with --image.
func getDefaultImage() string {
	apiVersion := version.APIVersion()
	if apiVersion != "dev" && apiVersion != "" {
		return fmt.Sprintf("ghcr.io/bitroot/coflux:%s", apiVersion)
	}
	return "ghcr.io/bitroot/coflux:latest"
}

func runEngine(cmd *cobra.Command, args []string) error {
	noAuth, _ := cmd.Flags().GetBool("no-auth")
	superToken, _ := cmd.Flags().GetString("super-token")
	superTokenHash, _ := cmd.Flags().GetString("super-token-hash")

	port := viper.GetInt(engineKey("port"))
	if port == 0 {
		port = 7777
	}

	dataDir := viper.GetString(engineKey("data_dir"))
	if dataDir == "" {
		dataDir = "./data"
	}

	image := viper.GetString(engineKey("image"))
	docker := viper.GetBool(engineKey("docker")) || image != ""
	if image == "" {
		image = getDefaultImage()
	}

	// Found first, so that nothing's created if it can't be.
	binary := viper.GetString(engineKey("binary"))
	if binary != "" {
		// It's run from the data directory, so a relative path would be resolved
		// from there.
		abs, err := filepath.Abs(binary)
		if err != nil {
			return fmt.Errorf("failed to resolve %s: %w", binary, err)
		}
		binary = abs
	} else if !docker {
		var err error
		if binary, err = engineBinary(version.Version); err != nil {
			return err
		}
	}

	absDataDir, err := resolveDataDir(dataDir)
	if err != nil {
		return err
	}

	// The engine's settings, as KEY=value, whichever way it's run.
	var settings []string

	project := viper.GetString(engineKey("project"))
	publicHost := viper.GetString(engineKey("public_host"))
	if project == "" && !strings.HasPrefix(publicHost, "%") {
		project = "default"
		fmt.Printf("No project specified, using %q\n", project)
	}
	if project != "" {
		settings = append(settings, "COFLUX_PROJECT="+project)
	}
	if publicHost != "" {
		settings = append(settings, "COFLUX_PUBLIC_HOST="+publicHost)
	}
	if noAuth {
		settings = append(settings, "COFLUX_REQUIRE_AUTH=false")
	}

	// Handle super token: flag takes precedence, then config
	tokenHash := superTokenHash
	if superToken != "" {
		tokenHash = hashToken(superToken)
	} else if tokenHash == "" {
		// Check config file values
		if t := viper.GetString(engineKey("super_token")); t != "" {
			tokenHash = hashToken(t)
		} else if h := viper.GetString(engineKey("super_token_hash")); h != "" {
			tokenHash = h
		}
	}
	if tokenHash != "" {
		settings = append(settings, "COFLUX_SUPER_TOKEN_HASH="+tokenHash)
	}

	if secret := viper.GetString(engineKey("secret")); secret != "" {
		settings = append(settings, "COFLUX_SECRET="+secret)
	}
	if teams := viper.GetStringSlice(engineKey("studio_teams")); len(teams) > 0 {
		settings = append(settings, "COFLUX_STUDIO_TEAMS="+strings.Join(teams, ","))
	}
	if types := viper.GetStringSlice(engineKey("launcher_types")); len(types) > 0 {
		settings = append(settings, "COFLUX_LAUNCHER_TYPES="+strings.Join(types, ","))
	}
	if studioURL := viper.GetString(engineKey("studio_url")); studioURL != "" {
		settings = append(settings, "COFLUX_STUDIO_URL="+studioURL)
	}
	if origins := viper.GetStringSlice(engineKey("allow_origins")); len(origins) > 0 {
		settings = append(settings, "COFLUX_ALLOW_ORIGINS="+strings.Join(origins, ","))
	}

	// Check config-level auth setting (--no-auth flag handled above)
	if !noAuth {
		if auth := viper.Get(engineKey("auth")); auth != nil {
			if authBool, ok := auth.(bool); ok && !authBool {
				settings = append(settings, "COFLUX_REQUIRE_AUTH=false")
			}
		}
	}

	fmt.Printf("Starting the Coflux engine on port %d...\n", port)
	fmt.Printf("Data directory: %s\n", absDataDir)

	if binary != "" {
		return runNative(binary, port, absDataDir, settings)
	}

	// Determine pull policy based on image name
	pullPolicy := "always"
	if len(image) >= 7 && image[:7] == "sha256:" {
		pullPolicy = "missing"
	}

	dockerArgs := []string{
		"run",
		"--rm",
		"--pull", pullPolicy,
		"--publish", fmt.Sprintf("%d:7777", port),
		"--volume", fmt.Sprintf("%s:/data", absDataDir),
	}
	for _, setting := range settings {
		dockerArgs = append(dockerArgs, "--env", setting)
	}
	dockerArgs = append(dockerArgs, image)

	// Run docker in its own process group so that Ctrl+C doesn't go
	// directly to it. Instead, Go catches the signal and sends SIGTERM
	// to docker, which proxies it to the container for a clean shutdown.
	dockerCmd := exec.Command("docker", dockerArgs...)
	dockerCmd.Stdout = os.Stdout
	dockerCmd.Stderr = os.Stderr
	dockerCmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := dockerCmd.Start(); err != nil {
		return fmt.Errorf("failed to start docker: %w", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		<-sigCh
		dockerCmd.Process.Signal(syscall.SIGTERM)
	}()

	if err := dockerCmd.Wait(); err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			os.Exit(exitErr.ExitCode())
		}
		return fmt.Errorf("docker exited with error: %w", err)
	}

	return nil
}

// hashToken returns the SHA-256 hex digest of a token
func hashToken(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// resolveDataDir resolves and creates the data directory
func resolveDataDir(dir string) (string, error) {
	// Get absolute path
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("failed to resolve data directory: %w", err)
	}

	// Create directory if it doesn't exist
	if err := os.MkdirAll(absDir, 0755); err != nil {
		return "", fmt.Errorf("failed to create data directory: %w", err)
	}

	return absDir, nil
}
