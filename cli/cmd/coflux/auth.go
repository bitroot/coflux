package main

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"

	"github.com/bitroot/coflux/cli/internal/auth"
	"github.com/spf13/cobra"
)

var loginCmd = &cobra.Command{
	Use:   "login",
	Short: "Authenticate with Coflux Studio",
	Args:  noArgs,
	Long: `Authenticate with Coflux Studio using the device authorization flow.

This opens a browser to complete authentication, and stores the device token
that Studio gives for this machine. The CLI exchanges it for a short-lived
project token whenever it needs to reach an engine as a member of a team (see
--team), and sends it nowhere but the Studio that gave it.

A login is kept for each Studio, so logging in to another (COFLUX_STUDIO_URL)
leaves this one as it is.`,
	RunE: runLogin,
}

var logoutCmd = &cobra.Command{
	Use:   "logout",
	Short: "Remove stored authentication credentials",
	Args:  noArgs,
	Long: `Remove the stored login to Coflux Studio, and the project tokens it got,
and have Studio revoke the device token, so that it's no use to anyone else.

Only the login to the Studio in use (COFLUX_STUDIO_URL, or the default) is
removed, unless --all is given.`,
	RunE: runLogout,
}

var (
	loginNoBrowser bool
	logoutAll      bool
)

func init() {
	loginCmd.Flags().BoolVar(&loginNoBrowser, "no-browser", false, "Don't open a browser automatically")
	logoutCmd.Flags().BoolVar(&logoutAll, "all", false, "Remove the login to every Studio")
}

func runLogin(cmd *cobra.Command, args []string) error {
	url := getStudioURL()
	fmt.Printf("Starting authentication with Coflux %s...\n", studioName(url))

	// Get hostname for device name
	hostname, _ := os.Hostname()

	// Start device flow
	start, err := auth.StartDeviceFlow(url, hostname)
	if err != nil {
		return fmt.Errorf("failed to start authentication: %w", err)
	}

	// Show verification URL to user
	fmt.Printf("\nPlease open this URL in your browser to authenticate:\n\n")
	fmt.Printf("  %s\n\n", start.VerificationURI)

	// Try to open browser automatically
	if !loginNoBrowser {
		if openErr := openBrowser(start.VerificationURI); openErr != nil {
			fmt.Println("(Unable to open browser automatically)")
		}
	}

	fmt.Println("Waiting for authentication...")

	// Poll for token
	interval := max(start.Interval, 5)
	result, err := auth.PollForToken(start.DeviceCode, url, interval, start.ExpiresIn)
	if err != nil {
		return fmt.Errorf("authentication failed: %w", err)
	}

	// Save credentials, for this Studio alone
	creds := &auth.Credentials{
		DeviceToken: result.AccessToken,
		UserEmail:   result.UserEmail,
		UserID:      result.UserID,
	}
	if err := auth.SaveCredentials(url, creds); err != nil {
		return fmt.Errorf("failed to save credentials: %w", err)
	}

	fmt.Printf("\nAuthentication successful!")
	if result.UserEmail != "" {
		fmt.Printf(" Logged in as %s", result.UserEmail)
	}
	fmt.Println()

	return nil
}

func runLogout(cmd *cobra.Command, args []string) error {
	urls := []string{getStudioURL()}
	if logoutAll {
		var err error
		if urls, err = auth.Logins(); err != nil {
			return fmt.Errorf("failed to read credentials: %w", err)
		}
		if len(urls) == 0 {
			fmt.Println("Not logged in to any Studio.")
			return nil
		}
	}

	for _, url := range urls {
		creds, err := auth.LoadCredentials(url)
		if err != nil {
			return fmt.Errorf("failed to read credentials: %w", err)
		}
		if creds == nil {
			fmt.Printf("Not logged in to %s.\n", studioName(url))
			continue
		}
		// The login is forgotten here whether or not Studio can be told.
		revokeErr := auth.Revoke(url, creds.DeviceToken)
		if _, err := auth.ClearCredentials(url); err != nil {
			return fmt.Errorf("failed to clear credentials: %w", err)
		}
		fmt.Printf("Logged out of %s.\n", studioName(url))
		if revokeErr != nil {
			fmt.Printf("  It couldn't be told (%v), so this device is still listed there, where it can be revoked.\n", revokeErr)
		}
	}
	return nil
}

// openBrowser opens a URL in the default browser
func openBrowser(url string) error {
	var cmd *exec.Cmd

	switch runtime.GOOS {
	case "linux":
		cmd = exec.Command("xdg-open", url)
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		cmd = exec.Command("cmd", "/c", "start", url)
	default:
		return fmt.Errorf("unsupported platform")
	}

	return cmd.Start()
}
