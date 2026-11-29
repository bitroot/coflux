package auth

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// DefaultStudioURL is the Studio that's used unless another is named.
const DefaultStudioURL = "https://studio.coflux.com"

var (
	ErrDeviceFlowExpired = errors.New("device code has expired")
	ErrNoToken           = errors.New("not logged in")
	ErrTokenInvalid      = errors.New("login is invalid or has expired")
)

// DeviceFlowStart is the response from starting device flow
type DeviceFlowStart struct {
	DeviceCode      string `json:"device_code"`
	VerificationURI string `json:"verification_uri"`
	ExpiresIn       int    `json:"expires_in"`
	Interval        int    `json:"interval"`
}

// DeviceFlowResult is the successful result of device flow
type DeviceFlowResult struct {
	AccessToken string `json:"access_token"`
	UserEmail   string `json:"user_email"`
	UserID      string `json:"user_id"`
}

// Credentials are what logging in to a Studio leaves: the device token it
// gave, and whose account it's for. The device token is what Studio knows
// this login by. It's only ever sent to the Studio that gave it, to be
// exchanged for project tokens, and never to an engine.
type Credentials struct {
	DeviceToken string `json:"device_token"`
	// For whoever reads the file: nothing goes by it.
	UserEmail string `json:"user_email,omitempty"`
	// The account's ID, which is what the login is kept under.
	UserID string `json:"-"`
}

// studioLogins is the logins to one Studio, by the ID of the account each is
// for. Only one is kept so far (logging in replaces it), but there's a place
// for a login to each of someone's accounts at a Studio.
type studioLogins map[string]Credentials

// inUse is the login to use, or nil if there's none: the one there is. Were
// there several, it's the first by ID, so that it's at least always the same.
func (l studioLogins) inUse() *Credentials {
	ids := make([]string, 0, len(l))
	for id := range l {
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	creds := l[ids[0]]
	creds.UserID = ids[0]
	return &creds
}

// credentialsFile is the credentials file: the logins to each Studio, by its
// URL.
type credentialsFile map[string]studioLogins

// accountKey is what an account's login is kept under: its ID, or failing
// that (a Studio that didn't say) its email.
func accountKey(creds *Credentials) string {
	if creds.UserID != "" {
		return creds.UserID
	}
	if creds.UserEmail != "" {
		return creds.UserEmail
	}
	return "default"
}

// TokenCacheEntry cached project token
type TokenCacheEntry struct {
	Token     string  `json:"token"`
	ExpiresAt float64 `json:"expires_at"`
}

// studioKey is what a Studio's login and its cached tokens are kept under.
func studioKey(studioURL string) string {
	return strings.TrimRight(studioURL, "/")
}

// GetCredentialsPath returns the path to the credentials file
func GetCredentialsPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	configDir := filepath.Join(home, ".config", "coflux")
	if err := os.MkdirAll(configDir, 0755); err != nil {
		return "", err
	}
	return filepath.Join(configDir, "credentials.json"), nil
}

// loadCredentialsFile reads every Studio's logins. A file that can't be read
// as one is taken to have none.
func loadCredentialsFile() (credentialsFile, error) {
	path, err := GetCredentialsPath()
	if err != nil {
		return nil, err
	}

	file := credentialsFile{}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return file, nil
	}
	if err != nil {
		return nil, err
	}

	// Before 0.13 the file held one login, without saying which Studio it was
	// for. It's taken to be the default's, as that's where almost every login
	// was to, and so that the token goes nowhere else.
	var old struct {
		StudioToken string `json:"studio_token"`
		UserEmail   string `json:"user_email"`
		UserID      string `json:"user_id"`
	}
	if err := json.Unmarshal(data, &old); err == nil && old.StudioToken != "" {
		creds := &Credentials{DeviceToken: old.StudioToken, UserEmail: old.UserEmail, UserID: old.UserID}
		file[DefaultStudioURL] = studioLogins{accountKey(creds): *creds}
		return file, nil
	}

	var stored map[string]json.RawMessage
	if err := json.Unmarshal(data, &stored); err != nil {
		return file, nil
	}
	for url, raw := range stored {
		// Anything that isn't a Studio's logins is passed over, and so goes
		// when the file's next written.
		var logins studioLogins
		if !isStudioURL(url) || json.Unmarshal(raw, &logins) != nil {
			continue
		}
		for id, creds := range logins {
			if creds.DeviceToken == "" {
				delete(logins, id)
			}
		}
		if len(logins) > 0 {
			file[url] = logins
		}
	}
	return file, nil
}

func isStudioURL(key string) bool {
	return strings.HasPrefix(key, "https://") || strings.HasPrefix(key, "http://")
}

// saveCredentialsFile writes every Studio's logins, or removes the file if
// there are none.
func saveCredentialsFile(file credentialsFile) error {
	path, err := GetCredentialsPath()
	if err != nil {
		return err
	}
	if len(file) == 0 {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}

	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0600)
}

// LoadCredentials loads the login to a Studio, which is nil if there's none.
func LoadCredentials(studioURL string) (*Credentials, error) {
	file, err := loadCredentialsFile()
	if err != nil {
		return nil, err
	}
	return file[studioKey(studioURL)].inUse(), nil
}

// SaveCredentials saves the login to a Studio, in place of any there was
// (whichever account's), leaving those to other Studios as they are. The
// project tokens the last login got aren't this one's, so they go.
func SaveCredentials(studioURL string, creds *Credentials) error {
	file, err := loadCredentialsFile()
	if err != nil {
		return err
	}
	file[studioKey(studioURL)] = studioLogins{accountKey(creds): *creds}
	if err := saveCredentialsFile(file); err != nil {
		return err
	}
	return ClearTokenCache(studioURL)
}

// ClearCredentials removes the login to a Studio, and the project tokens it
// got. False if there wasn't one.
func ClearCredentials(studioURL string) (bool, error) {
	file, err := loadCredentialsFile()
	if err != nil {
		return false, err
	}
	_, found := file[studioKey(studioURL)]
	delete(file, studioKey(studioURL))
	if err := saveCredentialsFile(file); err != nil {
		return false, err
	}
	return found, ClearTokenCache(studioURL)
}

// Logins returns the Studios that are logged in to, by URL.
func Logins() ([]string, error) {
	file, err := loadCredentialsFile()
	if err != nil {
		return nil, err
	}
	urls := make([]string, 0, len(file))
	for url := range file {
		urls = append(urls, url)
	}
	sort.Strings(urls)
	return urls, nil
}

// Revoke has a Studio revoke the device token it gave, so that it's no use
// to anyone once it's forgotten here. An error if Studio couldn't be told.
func Revoke(studioURL, deviceToken string) error {
	req, err := http.NewRequest("POST", studioKey(studioURL)+"/api/auth/device/revoke", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+deviceToken)
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("unexpected response: %d", resp.StatusCode)
	}
	return nil
}

// GetDeviceToken returns the device token for a Studio
func GetDeviceToken(studioURL string) (string, error) {
	creds, err := LoadCredentials(studioURL)
	if err != nil {
		return "", err
	}
	if creds == nil || creds.DeviceToken == "" {
		return "", ErrNoToken
	}
	return creds.DeviceToken, nil
}

// StartDeviceFlow initiates the device flow authentication
func StartDeviceFlow(studioURL, name string) (*DeviceFlowStart, error) {
	url := studioURL + "/api/auth/device"

	body := map[string]string{"name": name}
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	resp, err := http.Post(url, "application/json", bytes.NewReader(jsonBody))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("failed to start device flow: %s", string(body))
	}

	var result DeviceFlowStart
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return &result, nil
}

// PollForToken polls for the device flow token until approved or expired
func PollForToken(deviceCode, studioURL string, interval, timeout int) (*DeviceFlowResult, error) {
	url := studioURL + "/api/auth/device/token"
	startTime := time.Now()
	client := &http.Client{}

	for time.Since(startTime).Seconds() < float64(timeout) {
		body := map[string]string{"device_code": deviceCode}
		jsonBody, _ := json.Marshal(body)

		req, err := http.NewRequest("POST", url, bytes.NewReader(jsonBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}

		if resp.StatusCode == http.StatusOK {
			var result DeviceFlowResult
			if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
				_ = resp.Body.Close()
				return nil, err
			}
			_ = resp.Body.Close()
			return &result, nil
		}

		if resp.StatusCode == http.StatusBadRequest {
			var errResp struct {
				Error            string `json:"error"`
				ErrorDescription string `json:"error_description"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&errResp); err == nil {
				_ = resp.Body.Close()
				switch errResp.Error {
				case "authorization_pending":
					time.Sleep(time.Duration(interval) * time.Second)
					continue
				case "expired_token":
					return nil, ErrDeviceFlowExpired
				default:
					return nil, fmt.Errorf("%s: %s", errResp.Error, errResp.ErrorDescription)
				}
			}
		}

		_ = resp.Body.Close()
		return nil, fmt.Errorf("unexpected response: %d", resp.StatusCode)
	}

	return nil, ErrDeviceFlowExpired
}

// Token cache functions

func getTokenCachePath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	configDir := filepath.Join(home, ".config", "coflux")
	if err := os.MkdirAll(configDir, 0755); err != nil {
		return "", err
	}
	return filepath.Join(configDir, "token_cache.json"), nil
}

func loadTokenCache() (map[string]TokenCacheEntry, error) {
	path, err := getTokenCachePath()
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return make(map[string]TokenCacheEntry), nil
	}
	if err != nil {
		return nil, err
	}

	var cache map[string]TokenCacheEntry
	if err := json.Unmarshal(data, &cache); err != nil || cache == nil {
		return make(map[string]TokenCacheEntry), nil
	}
	return cache, nil
}

// saveTokenCache writes the cache, without what's expired: nothing else
// takes those out. With nothing left, there's no file.
func saveTokenCache(cache map[string]TokenCacheEntry) error {
	path, err := getTokenCachePath()
	if err != nil {
		return err
	}

	now := float64(time.Now().Unix())
	for key, entry := range cache {
		if entry.ExpiresAt <= now {
			delete(cache, key)
		}
	}
	if len(cache) == 0 {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	data, err := json.Marshal(cache)
	if err != nil {
		return err
	}

	return os.WriteFile(path, data, 0600)
}

// cacheKey is what a project token is cached under: the Studio that gave it,
// then the team and host it's for. A Studio's URL has no space in it, so its
// tokens are the ones whose keys begin with it and a space. They're the
// tokens of whichever account is logged in to it, as logging in drops them.
func cacheKey(studioURL, team, host string) string {
	return studioKey(studioURL) + " " + team + ":" + host
}

// ClearTokenCache removes the project tokens a Studio gave
func ClearTokenCache(studioURL string) error {
	cache, err := loadTokenCache()
	if err != nil {
		return err
	}
	prefix := studioKey(studioURL) + " "
	for key := range cache {
		if strings.HasPrefix(key, prefix) {
			delete(cache, key)
		}
	}
	return saveTokenCache(cache)
}

// RefusedError is Studio declining to give a project token, for a login
// that's good: the user isn't in the team, say, or the team wants a more
// recent login than this. What it says is for whoever's asking to read.
type RefusedError struct {
	StatusCode int
	// Studio's code for why, and what it has to say about it, if anything.
	Code        string
	Description string
}

func (e *RefusedError) Error() string {
	switch {
	case e.Description != "":
		return e.Description
	case e.Code != "":
		return e.Code
	}
	return fmt.Sprintf("HTTP %d", e.StatusCode)
}

// LoginRequired reports whether Studio says that logging in again is what
// would put it right.
func (e *RefusedError) LoginRequired() bool {
	return e.Code == "login_required"
}

// ExchangeForProjectToken exchanges a Studio's device token for a project
// token: a JWT, good for a while, that an engine takes. With no device token
// given, it's the one stored for the Studio. With no team, it's for the one
// team of the user's that has a project at the host, if Studio finds one.
func ExchangeForProjectToken(team, host, studioURL, deviceToken string) (string, int, error) {
	if deviceToken == "" {
		var err error
		deviceToken, err = GetDeviceToken(studioURL)
		if err != nil {
			return "", 0, err
		}
	}

	url := studioKey(studioURL) + "/api/auth/project-token"
	body := map[string]string{"host": host}
	if team != "" {
		body["team"] = team
	}
	jsonBody, _ := json.Marshal(body)

	req, err := http.NewRequest("POST", url, bytes.NewReader(jsonBody))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+deviceToken)

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusUnauthorized {
		return "", 0, ErrTokenInvalid
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		var refusal struct {
			Error            string `json:"error"`
			ErrorDescription string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &refusal)
		return "", 0, &RefusedError{
			StatusCode:  resp.StatusCode,
			Code:        refusal.Error,
			Description: refusal.ErrorDescription,
		}
	}

	var result struct {
		Token     string `json:"token"`
		ExpiresIn int    `json:"expiresIn"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", 0, err
	}

	return result.Token, result.ExpiresIn, nil
}

// GetProjectToken gets a project token, using cache if available
func GetProjectToken(team, host, studioURL string, refreshBuffer int) (string, error) {
	creds, err := LoadCredentials(studioURL)
	if err != nil {
		return "", err
	}
	if creds == nil || creds.DeviceToken == "" {
		return "", ErrNoToken
	}
	cache, err := loadTokenCache()
	if err != nil {
		return "", err
	}

	key := cacheKey(studioURL, team, host)
	if entry, ok := cache[key]; ok {
		if float64(time.Now().Unix()) < entry.ExpiresAt-float64(refreshBuffer) {
			return entry.Token, nil
		}
	}

	// Exchange for new token
	token, expiresIn, err := ExchangeForProjectToken(team, host, studioURL, creds.DeviceToken)
	if err != nil {
		return "", err
	}

	// Cache the result
	cache[key] = TokenCacheEntry{
		Token:     token,
		ExpiresAt: float64(time.Now().Unix()) + float64(expiresIn),
	}
	if err := saveTokenCache(cache); err != nil {
		// Log warning but don't fail
	}

	return token, nil
}
