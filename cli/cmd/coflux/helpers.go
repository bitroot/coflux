package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bitroot/coflux/cli/internal/api"
	"github.com/bitroot/coflux/cli/internal/auth"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

// getStudioURL returns the Studio to log in to, and to get project tokens
// from: COFLUX_STUDIO_URL, or the default.
func getStudioURL() string {
	if url := strings.TrimRight(os.Getenv("COFLUX_STUDIO_URL"), "/"); url != "" {
		return url
	}
	return auth.DefaultStudioURL
}

// studioName is how a Studio is named in messages: the default needs no more
// than that it's Studio, and any other is said by its URL.
func studioName(url string) string {
	if url == auth.DefaultStudioURL {
		return "Studio"
	}
	return "Studio at " + url
}

// resolveToken resolves the token to send to the engine: one that's given, or
// with a team, a project token from Studio. With neither, an engine with
// authentication off needs none. One that wants a token is asked for at
// Studio, if it's logged in to, which knows whether just one of the user's
// teams has a project at the host. Studio isn't asked about an engine that
// lets a request in without a token, so it's told nothing of those.
func resolveToken() (string, error) {
	token := getToken()
	if token != "" {
		return token, nil
	}

	team := getTeam()
	if team != "" {
		url := getStudioURL()
		token, err := auth.GetProjectToken(team, getHost(), url, 60)
		if errors.Is(err, auth.ErrNoToken) {
			return "", fmt.Errorf("not logged in to %s (run 'coflux login' to authenticate)", studioName(url))
		}
		if errors.Is(err, auth.ErrTokenInvalid) {
			return "", fmt.Errorf("the login to %s is invalid or has expired (run 'coflux login' to authenticate)", studioName(url))
		}
		// The login's good, but Studio won't give a token for this: it says why.
		var refused *auth.RefusedError
		if errors.As(err, &refused) {
			hint := ""
			if refused.LoginRequired() {
				hint = " (run 'coflux login' to authenticate)"
			}
			return "", fmt.Errorf("%s gave no token for team %s at %s: %s%s", studioName(url), team, getHost(), refused, hint)
		}
		return token, err
	}

	host, url := getHost(), getStudioURL()
	if creds, err := auth.LoadCredentials(url); host == "" || err != nil || creds == nil {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if !api.NewClient(host, isSecure(), "").WantsToken(ctx) {
		return "", nil
	}
	token, err := auth.GetProjectToken("", host, url, 60)
	// Studio can't tell which team it's for, which is something to be told.
	// Whatever else stops it giving one, the engine's refusal says what to do.
	var refused *auth.RefusedError
	if errors.As(err, &refused) && refused.Code == "team_required" {
		return "", fmt.Errorf("%s: set a team (--team, COFLUX_TEAM, or team in coflux.toml), or give a token (--token)", refused)
	}
	return token, nil
}

// newClient creates a new API client with resolved config
func newClient() (*api.Client, error) {
	token, err := resolveToken()
	if err != nil {
		return nil, err
	}
	return api.NewClient(getHost(), isSecure(), token), nil
}

// noArgs refuses arguments to a command that takes none, which cobra would
// otherwise ignore.
func noArgs(cmd *cobra.Command, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unexpected argument %q: '%s' takes none", args[0], cmd.CommandPath())
	}
	return nil
}

// noWorkspaceArg is noArgs for a command that acts on the workspace, which is
// the one configured rather than one named as an argument: ignoring the
// argument would have the command act on another workspace than was meant.
func noWorkspaceArg(cmd *cobra.Command, args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unexpected argument %q: '%s' acts on the workspace given with --workspace (-w)", args[0], cmd.CommandPath())
	}
	return nil
}

// requireWorkspace returns the workspace name or an error if not set
func requireWorkspace() (string, error) {
	ws := getWorkspace()
	if ws == "" {
		return "", fmt.Errorf("workspace is required (use --workspace, COFLUX_WORKSPACE, or set in config)")
	}
	return ws, nil
}

// ensureWorkspaceID resolves a workspace name to its external ID, creating the workspace if needed
func ensureWorkspaceID(ctx context.Context, client *api.Client, name string) (string, error) {
	id, err := resolveWorkspaceID(ctx, client, name)
	if err == nil {
		return id, nil
	}
	return client.CreateWorkspace(ctx, name, nil)
}

// resolveWorkspaceID resolves a workspace name to its external ID
func resolveWorkspaceID(ctx context.Context, client *api.Client, name string) (string, error) {
	workspaces, err := client.GetWorkspaces(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to get workspaces: %w", err)
	}
	for id, ws := range workspaces {
		if getString(ws, "name") == name {
			return id, nil
		}
	}
	return "", fmt.Errorf("workspace not found: %s", name)
}

// isOutput returns whether the given output format is requested
func isOutput(format string) bool {
	return viper.GetString("output") == format
}

// outputJSON marshals v as indented JSON and prints it to stdout
func outputJSON(v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

// splitTarget splits a "module/target" string into module and target name.
// Splits on the last '/' to allow module names containing '/'.
func splitTarget(fullName string) (module, name string) {
	for i := len(fullName) - 1; i >= 0; i-- {
		if fullName[i] == '/' {
			return fullName[:i], fullName[i+1:]
		}
	}
	return "", fullName
}

// printTable prints a formatted table
func printTable(headers []string, rows [][]string) {
	if len(rows) == 0 {
		return
	}

	// Column widths are in runes, which is what fmt pads to: a value
	// rendered with "↦" or "…" is wider in bytes than it shows.
	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = utf8.RuneCountInString(h)
	}
	for _, row := range rows {
		for i, cell := range row {
			if n := utf8.RuneCountInString(cell); i < len(widths) && n > widths[i] {
				widths[i] = n
			}
		}
	}

	// Print headers
	for i, h := range headers {
		fmt.Printf("%-*s  ", widths[i], h)
	}
	fmt.Println()

	// Print rows
	for _, row := range rows {
		for i, cell := range row {
			if i < len(widths) {
				fmt.Printf("%-*s  ", widths[i], cell)
			}
		}
		fmt.Println()
	}
}

// formatTimestamp formats a Unix timestamp
func formatTimestamp(ts int64) string {
	if ts == 0 {
		return ""
	}
	t := time.Unix(ts, 0).UTC()
	return t.Format("2006-01-02 15:04:05 UTC")
}

// humanSize formats bytes as human-readable size
func humanSize(bytes int64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d bytes", bytes)
	}
	value := float64(bytes) / 1024
	for _, unit := range []string{"KiB", "MiB", "GiB"} {
		if value < 1024 {
			return fmt.Sprintf("%.1f%s", value, unit)
		}
		value /= 1024
	}
	return fmt.Sprintf("%.1fTiB", value)
}

// compareIDs orders ids made of parts separated by ':' ("R1:10",
// "R1:2:3"), comparing the parts that are numbers as numbers, so that step
// 10 comes after step 9.
func compareIDs(a, b string) int {
	as, bs := strings.Split(a, ":"), strings.Split(b, ":")
	for i := 0; i < len(as) && i < len(bs); i++ {
		an, aErr := strconv.Atoi(as[i])
		bn, bErr := strconv.Atoi(bs[i])
		var c int
		if aErr == nil && bErr == nil {
			c = cmp.Compare(an, bn)
		} else {
			c = strings.Compare(as[i], bs[i])
		}
		if c != 0 {
			return c
		}
	}
	return cmp.Compare(len(as), len(bs))
}
