package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/bitroot/coflux/cli/internal/api"
	"github.com/bitroot/coflux/cli/internal/tags"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var poolsCmd = &cobra.Command{
	Use:   "pools",
	Short: "Manage pools",
}

func init() {
	poolsCmd.AddCommand(poolsListCmd)
	poolsCmd.AddCommand(poolsGetCmd)
	poolsCmd.AddCommand(poolsCreateCmd)
	poolsCmd.AddCommand(poolsUpdateCmd)
	poolsCmd.AddCommand(poolsDeleteCmd)
	poolsCmd.AddCommand(newPoolsWorkersCmd("workers"))
	poolsCmd.AddCommand(newPoolsWorkersCmd("launches"))
	poolsCmd.AddCommand(poolsDisableCmd)
	poolsCmd.AddCommand(poolsEnableCmd)
	poolsCmd.AddCommand(poolsRestartCmd)
	poolsCmd.AddCommand(poolsVersionsCmd)
	poolsCmd.AddCommand(poolsRestoreCmd)
	poolsCmd.AddCommand(poolsCheckCmd)
	poolsCmd.AddCommand(poolsDrainCmd)
	poolsCmd.AddCommand(poolsUndrainCmd)
	poolsCmd.AddCommand(poolsExportCmd)
	poolsCmd.AddCommand(poolsImportCmd)
}

// pools list
var poolsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List pools",
	Args:  noArgs,
	RunE:  runPoolsList,
}

func runPoolsList(cmd *cobra.Command, args []string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	pools, err := client.GetPools(cmd.Context(), workspaceID)
	if err != nil {
		return err
	}

	if isOutput("json") {
		return outputJSON(pools)
	}

	if len(pools) == 0 {
		fmt.Println("No pools found.")
		return nil
	}

	var rows [][]string
	for _, name := range slices.Sorted(maps.Keys(pools)) {
		pool := pools[name]
		launcher := ""
		if l, ok := pool["launcher"].(map[string]any); ok {
			launcher = getString(l, "type")
		}
		modules := "(all)"
		if m, ok := pool["modules"].([]any); ok && len(m) > 0 {
			var mods []string
			for _, mod := range m {
				if s, ok := mod.(string); ok {
					mods = append(mods, s)
				}
			}
			modules = strings.Join(mods, ",")
		}
		provides := encodeProvides(pool["provides"])
		accepts := encodeProvides(pool["accepts"])
		// An enabled pool whose launches are failing is as good as one that's
		// not there, so it's said here as its state.
		state := getString(pool, "state")
		if _, failing := pool["failing"].(map[string]any); failing && state == "active" {
			state = "failing"
		}
		rows = append(rows, []string{name, state, launcher, modules, provides, accepts})
	}

	printTable([]string{"Name", "State", "Launcher", "Modules", "Provides", "Accepts"}, rows)
	return nil
}

// pools get
var poolsGetCmd = &cobra.Command{
	Use:   "get <name>[@<version>]",
	Short: "Get pool configuration",
	Long: `Show a pool's configuration, as it is, or as it was at one of its versions
(see 'pools versions'):

  coflux pools get mypool
  coflux pools get mypool@7`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsGet,
}

// splitPoolVersion reads a pool named with one of its versions, as
// "<name>@<version>": the name, and the version, or zero if none's given.
func splitPoolVersion(arg string) (string, int, error) {
	name, version, found := strings.Cut(arg, "@")
	if !found {
		return arg, 0, nil
	}
	number, err := strconv.Atoi(version)
	if err != nil || number < 1 || name == "" {
		return "", 0, fmt.Errorf("invalid pool version '%s' (expected <name>@<version>, such as mypool@7)", arg)
	}
	return name, number, nil
}

// poolAtVersion gets a pool as it was at one of its versions.
func poolAtVersion(ctx context.Context, client *api.Client, workspaceID, name string, version int) (map[string]any, error) {
	versions, err := client.GetPoolVersions(ctx, workspaceID, name, 1, version+1)
	if err != nil {
		return nil, fmt.Errorf("failed to get pool '%s': %w", name, err)
	}
	if len(versions) == 0 || versions[0].Version != version {
		return nil, fmt.Errorf("pool '%s' has no version %d", name, version)
	}
	if versions[0].Pool == nil {
		return nil, fmt.Errorf("pool '%s' was deleted at version %d", name, version)
	}
	return versions[0].Pool, nil
}

func runPoolsGet(cmd *cobra.Command, args []string) error {
	name, version, err := splitPoolVersion(args[0])
	if err != nil {
		return err
	}

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	var pool map[string]any
	if version > 0 {
		pool, err = poolAtVersion(cmd.Context(), client, workspaceID, name, version)
		if err != nil {
			return err
		}
	} else {
		pool, err = client.GetPool(cmd.Context(), workspaceID, name)
		if err != nil {
			return fmt.Errorf("failed to get pool '%s': %w", name, err)
		}
	}

	if isOutput("json") {
		return outputJSON(pool)
	}

	if state := getString(pool, "state"); state != "" {
		fmt.Printf("State: %s\n", state)
	}
	if version := getFloat64(pool, "version"); version > 0 {
		fmt.Printf("Version: %d\n", int(version))
	}
	if failing, ok := pool["failing"].(map[string]any); ok {
		fmt.Printf("Failing: %s\n", describeFailing(failing))
	}

	// Modules (none means the pool hosts everything its workers find)
	if modules, ok := pool["modules"].([]any); ok && len(modules) > 0 {
		var mods []string
		for _, m := range modules {
			if s, ok := m.(string); ok {
				mods = append(mods, s)
			}
		}
		fmt.Printf("Modules: %s\n", strings.Join(mods, ", "))
	} else {
		fmt.Println("Modules: (all)")
	}

	// Provides
	if provides := encodeProvides(pool["provides"]); provides != "" {
		fmt.Printf("Provides: %s\n", provides)
	}

	// Accepts
	if accepts := encodeProvides(pool["accepts"]); accepts != "" {
		fmt.Printf("Accepts: %s\n", accepts)
	}

	// Idle timeout
	if idleTimeout, ok := pool["idleTimeoutMs"].(float64); ok {
		fmt.Printf("Idle timeout: %s\n", formatDurationMs(int64(idleTimeout)))
	}

	// Lifecycle
	if policy := getString(pool, "launchPolicy"); policy != "" {
		fmt.Printf("Launch policy: %s\n", policy)
	}
	if maxWorkers := getFloat64(pool, "maxWorkers"); maxWorkers > 0 {
		fmt.Printf("Max workers: %d\n", int(maxWorkers))
	}
	if maxExecutions := getFloat64(pool, "maxExecutions"); maxExecutions > 0 {
		fmt.Printf("Max executions: %d\n", int(maxExecutions))
	}
	if maxDuration, ok := pool["maxDurationMs"].(float64); ok {
		fmt.Printf("Max duration: %s\n", formatDurationMs(int64(maxDuration)))
	}

	// Launcher
	if launcher, ok := pool["launcher"].(map[string]any); ok {
		fmt.Printf("Launcher: %s\n", getString(launcher, "type"))
		if image := getString(launcher, "image"); image != "" {
			fmt.Printf("Image: %s\n", image)
		}
		if dir := getString(launcher, "directory"); dir != "" {
			fmt.Printf("Directory: %s\n", dir)
		}
		if dockerHost := getString(launcher, "dockerHost"); dockerHost != "" {
			fmt.Printf("Docker host: %s\n", dockerHost)
		}
		if mode := getString(launcher, "networkMode"); mode != "" {
			fmt.Printf("Network mode: %s\n", mode)
		}
		if ns := getString(launcher, "namespace"); ns != "" {
			fmt.Printf("Namespace: %s\n", ns)
		}
		if apiServer := getString(launcher, "apiServer"); apiServer != "" {
			insecure, _ := launcher["insecure"].(bool)
			if insecure {
				fmt.Printf("API server: %s (no verify)\n", apiServer)
			} else {
				fmt.Printf("API server: %s\n", apiServer)
			}
		} else if insecure, ok := launcher["insecure"].(bool); ok && insecure {
			fmt.Printf("API server: (no verify)\n")
		}
		if sa := getString(launcher, "serviceAccount"); sa != "" {
			fmt.Printf("Service account: %s\n", sa)
		}
		if policy := getString(launcher, "imagePullPolicy"); policy != "" {
			fmt.Printf("Image pull policy: %s\n", policy)
		}
		if secret := getString(launcher, "tokenSecret"); secret != "" {
			fmt.Printf("Token secret: %s\n", secret)
		}
		if caCert := getString(launcher, "caCert"); caCert != "" {
			fmt.Printf("CA certificate: %s\n", caCert)
		}
		if secrets := getStringSlice(launcher, "imagePullSecrets"); len(secrets) > 0 {
			fmt.Printf("Image pull secrets: %s\n", strings.Join(secrets, ", "))
		}
		if deadline := getFloat64(launcher, "activeDeadlineSeconds"); deadline > 0 {
			fmt.Printf("Active deadline: %ds\n", int(deadline))
		}
		printSettings("Resources", launcher["resources"])
		printSettings("Node selector", launcher["nodeSelector"])
		printSettings("Labels", launcher["labels"])
		printSettings("Annotations", launcher["annotations"])
		for _, field := range []struct{ name, key string }{
			{"Tolerations", "tolerations"},
			{"Host aliases", "hostAliases"},
			{"Volumes", "volumes"},
			{"Volume mounts", "volumeMounts"},
		} {
			if items, ok := launcher[field.key].([]any); ok && len(items) > 0 {
				encoded, _ := json.Marshal(items)
				fmt.Printf("%s: %s\n", field.name, encoded)
			}
		}
		if function := getString(launcher, "function"); function != "" {
			fmt.Printf("Function: %s\n", function)
		}
		if qualifier := getString(launcher, "qualifier"); qualifier != "" {
			fmt.Printf("Qualifier: %s\n", qualifier)
		}
		if cluster := getString(launcher, "cluster"); cluster != "" {
			fmt.Printf("Cluster: %s\n", cluster)
		}
		if taskDef := getString(launcher, "taskDefinition"); taskDef != "" {
			fmt.Printf("Task definition: %s\n", taskDef)
		}
		if region := getString(launcher, "region"); region != "" {
			fmt.Printf("Region: %s\n", region)
		}
		if container := getString(launcher, "containerName"); container != "" {
			fmt.Printf("Container: %s\n", container)
		}
		if provider := getString(launcher, "capacityProvider"); provider != "" {
			fmt.Printf("Capacity provider: %s\n", provider)
		} else if launchType := getString(launcher, "launchType"); launchType != "" {
			fmt.Printf("Launch type: %s\n", launchType)
		}
		if subnets := getStringSlice(launcher, "subnets"); len(subnets) > 0 {
			fmt.Printf("Subnets: %s\n", strings.Join(subnets, ", "))
		}
		if groups := getStringSlice(launcher, "securityGroups"); len(groups) > 0 {
			fmt.Printf("Security groups: %s\n", strings.Join(groups, ", "))
		}
		if publicIP, ok := launcher["assignPublicIp"].(bool); ok && publicIP {
			fmt.Printf("Public IP: yes\n")
		}
		if version := getString(launcher, "platformVersion"); version != "" {
			fmt.Printf("Platform version: %s\n", version)
		}
		if secrets, ok := launcher["credentialsSecrets"].(map[string]any); ok {
			fmt.Printf("Credentials:\n")
			fmt.Printf("  Access key ID: <%s>\n", secrets["accessKeyId"])
			fmt.Printf("  Secret access key: <%s>\n", secrets["secretAccessKey"])
		}
		if roleArn := getString(launcher, "roleArn"); roleArn != "" {
			fmt.Printf("Role ARN: %s\n", roleArn)
		}
		if externalID := getString(launcher, "roleExternalId"); externalID != "" {
			fmt.Printf("Role external ID: %s\n", externalID)
		}
		printIdentity(cmd.Context(), client, launcher, workspace, name)
		if endpoint := getString(launcher, "endpoint"); endpoint != "" {
			fmt.Printf("Endpoint: %s\n", endpoint)
		}
		printEngineHost(launcher)
		if adapter := getStringSlice(launcher, "adapter"); len(adapter) > 0 {
			fmt.Printf("Adapter: %s\n", strings.Join(adapter, " "))
		}
		if concurrency := getFloat64(launcher, "concurrency"); concurrency > 0 {
			fmt.Printf("Concurrency: %d\n", int(concurrency))
		}
		if env, ok := launcher["env"].(map[string]any); ok && len(env) > 0 {
			fmt.Printf("Environment:\n")
			for _, k := range sortedKeys(env) {
				fmt.Printf("  %s=%s\n", k, env[k])
			}
		}
		if secrets, ok := launcher["envSecrets"].(map[string]any); ok && len(secrets) > 0 {
			fmt.Printf("Secret environment:\n")
			for _, k := range sortedKeys(secrets) {
				fmt.Printf("  %s=<%s>\n", k, secrets[k])
			}
		}
	}

	return nil
}

// awsAudience is whom the engine's tokens for AWS are addressed to.
const awsAudience = "sts.amazonaws.com"

// printIdentity prints whom the engine's tokens say a pool is, where its role
// would be assumed with one: an ECS or Lambda pool with no credentials of its
// own, on an engine that signs tokens. It's what the role's trust policy is
// written against, so it's shown before there's a role as well.
func printIdentity(ctx context.Context, client *api.Client, launcher map[string]any, workspace, pool string) {
	if t := getString(launcher, "type"); t != "ecs" && t != "lambda" {
		return
	}
	if _, ok := launcher["credentialsSecrets"].(map[string]any); ok {
		return
	}
	// Left out if the engine can't be asked: the pool is still the pool.
	issuer, err := client.IdentityIssuer(ctx)
	if err != nil || issuer == "" {
		return
	}
	fmt.Printf("Identity:\n")
	fmt.Printf("  Issuer: %s\n", issuer)
	fmt.Printf("  Audience: %s\n", awsAudience)
	fmt.Printf("  Subject: workspace:%s:pool:%s\n", workspace, pool)
}

// pools versions
var poolsVersionsLimit int

var poolsVersionsCmd = &cobra.Command{
	Use:   "versions <name>",
	Short: "List a pool's versions",
	Long: `List a pool's versions, newest first. Each time a pool is saved or deleted
is a version of it, with who made it and what it changed. A deleted pool's
versions are kept. Each time it was enabled or disabled is listed too, but
isn't a version, as it changes none of the pool's settings.

'pools get <name>@<version>' shows the pool as it was at one, and
'pools restore <name>@<version>' puts it back to that.`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsVersions,
}

func init() {
	poolsVersionsCmd.Flags().IntVar(&poolsVersionsLimit, "limit", 50, "How many versions to list")
	poolsRestoreCmd.Flags().Bool("no-check", false, "Save it without asking its launcher whether it could launch")
}

func runPoolsVersions(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if poolsVersionsLimit < 1 {
		return fmt.Errorf("--limit must be at least 1")
	}
	versions, err := client.GetPoolVersions(cmd.Context(), workspaceID, name, poolsVersionsLimit, 0)
	if err != nil {
		return fmt.Errorf("failed to get pool '%s': %w", name, err)
	}

	if isOutput("json") {
		return outputJSON(versions)
	}

	principal := func(createdBy map[string]any) string {
		if createdBy == nil {
			return "-"
		}
		return fmt.Sprintf("%s %s", getString(createdBy, "type"), getString(createdBy, "externalId"))
	}
	var rows [][]string
	for _, version := range versions {
		// What was enabled or disabled at a version came after it.
		for _, switched := range version.States {
			change := "enabled"
			if switched.State == "disabled" {
				change = "disabled"
			}
			rows = append(rows, []string{"", formatTimestamp(switched.CreatedAt / 1000), principal(switched.CreatedBy), change})
		}
		rows = append(rows, []string{
			strconv.Itoa(version.Version),
			formatTimestamp(version.CreatedAt / 1000),
			principal(version.CreatedBy),
			describePoolVersion(version),
		})
	}
	printTable([]string{"Version", "When", "By", "Change"}, rows)
	if len(versions) == 0 {
		return nil
	}
	if oldest := versions[len(versions)-1].Version; oldest > 1 {
		fmt.Printf("%s(%d earlier; --limit for more)%s\n", colorDim, oldest-1, colorReset)
	}
	return nil
}

// describePoolVersion says how a version came about, and what it changed.
func describePoolVersion(version api.PoolVersion) string {
	const shown = 3
	var changes []string
	for i, change := range version.Changes {
		if i == shown {
			changes = append(changes, fmt.Sprintf("and %d more", len(version.Changes)-shown))
			break
		}
		changes = append(changes, describePoolChange(change))
	}
	summary := strings.Join(changes, ", ")
	switch version.Change {
	case "updated":
		return summary
	case "restored":
		text := "restored"
		if version.RestoredFrom != nil {
			text += fmt.Sprintf(" from %d", *version.RestoredFrom)
		}
		if summary != "" {
			text += ": " + summary
		}
		return text
	}
	return version.Change
}

// describePoolChange says what became of one setting, named as 'pools update
// --set' names it: a launcher's settings by themselves, and a duration as one.
func describePoolChange(change api.PoolChange) string {
	name := strings.TrimPrefix(change.Path, "launcher.")
	show := func(value any) string {
		switch v := value.(type) {
		case string:
			return v
		case float64:
			if strings.HasSuffix(name, "Ms") {
				return formatDurationMs(int64(v))
			}
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
		encoded, _ := json.Marshal(value)
		return string(encoded)
	}
	before, after := show(change.Before), show(change.After)
	name = strings.TrimSuffix(name, "Ms")
	switch {
	case change.Before == nil:
		return fmt.Sprintf("%s set to %s", name, after)
	case change.After == nil:
		return fmt.Sprintf("%s unset (was %s)", name, before)
	}
	return fmt.Sprintf("%s: %s → %s", name, before, after)
}

// pools restore
var poolsRestoreCmd = &cobra.Command{
	Use:   "restore <name>@<version>",
	Short: "Put a pool back to how it was at a version",
	Long: `Put a pool back to how it was at one of its versions (see 'pools versions'),
as a new version of it. It's saved as any change to it is: its launcher is
asked first whether it could launch it (unless --no-check), and its workers
are replaced if what they're started with is different. Whether the pool is
enabled is left as it is.

A pool that's been deleted is made again (enabled, as a new pool would be):

  coflux pools restore mypool@7`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsRestore,
}

func runPoolsRestore(cmd *cobra.Command, args []string) error {
	name, version, err := splitPoolVersion(args[0])
	if err != nil {
		return err
	}
	if version == 0 {
		return fmt.Errorf("which version of '%s' to restore isn't given (as %s@<version>; see 'coflux pools versions %s')", name, name, name)
	}

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	restored, err := client.RestorePool(cmd.Context(), workspaceID, name, version, checkFlag(cmd))
	var warnings []api.PoolSaveWarning
	if restored != nil {
		warnings = restored.Warnings
	}
	if err := savedPools(warnings, err); err != nil {
		if err.Error() == "not_found" {
			return fmt.Errorf("pool '%s' has no version %d", name, version)
		}
		if err.Error() == "version_deleted" {
			return fmt.Errorf("pool '%s' was deleted at version %d, which isn't something to restore it to", name, version)
		}
		return err
	}

	if !restored.Changed {
		fmt.Printf("Pool '%s' is already as it was at version %d.\n", name, version)
		return nil
	}
	fmt.Printf("Restored pool '%s' to version %d, as version %d.\n", name, version, restored.Version)
	return nil
}

// describeFailing says how a pool's launches are failing: how many in a row,
// what the latest was, and when it's next tried.
func describeFailing(failing map[string]any) string {
	count := int(getFloat64(failing, "failures"))
	text := fmt.Sprintf("%d launches in a row", count)
	if count == 1 {
		text = "its last launch"
	}
	if failure := getString(failing, "error"); failure != "" {
		text += " (" + failure + ")"
	}
	if wait := int64(getFloat64(failing, "retryAt")) - time.Now().UnixMilli(); wait > 0 {
		text += ", next tried in " + formatDurationMs((wait+999)/1000*1000)
	}
	return text
}

// printSettings prints a launcher setting that's a map, a line for each of
// its values, named as it would be on --set (resources.limits.memory).
func printSettings(title string, value any) {
	settings, ok := value.(map[string]any)
	if !ok || len(settings) == 0 {
		return
	}
	fmt.Printf("%s:\n", title)
	printSettingLines("", settings)
}

func printSettingLines(prefix string, settings map[string]any) {
	for _, key := range sortedKeys(settings) {
		if nested, ok := settings[key].(map[string]any); ok {
			printSettingLines(prefix+key+".", nested)
		} else {
			fmt.Printf("  %s%s=%v\n", prefix, key, settings[key])
		}
	}
}

// pools workers (and the deprecated pools launches)
var poolsWorkersWatch bool

func newPoolsWorkersCmd(use string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   use + " <pool> [worker-id]",
		Short: "Show a pool's workers",
		Long: `Show a pool's workers, newest first, including those that have stopped or
failed to start. With a worker ID, shows the details of that worker.

Use --watch to stream live updates.`,
		Args: cobra.RangeArgs(1, 2),
		RunE: runPoolsWorkers,
	}
	cmd.Flags().BoolVar(&poolsWorkersWatch, "watch", false, "Watch for changes")

	if use == "launches" {
		cmd.Hidden = true
		cmd.Short = "Deprecated: use 'coflux pools workers'"
		cmd.SetHelpFunc(func(c *cobra.Command, args []string) {
			warnLaunchesCommand()
			c.Parent().HelpFunc()(c, args)
		})
	}
	return cmd
}

func warnLaunchesCommand() {
	fmt.Fprintln(os.Stderr, "warning: 'coflux pools launches' is deprecated; use 'coflux pools workers'")
}

func runPoolsWorkers(cmd *cobra.Command, args []string) error {
	if cmd.Name() == "launches" {
		warnLaunchesCommand()
	}

	poolName := args[0]

	if len(args) == 2 {
		return runPoolsWorkerDetail(cmd, poolName, args[1])
	}

	if poolsWorkersWatch {
		return runPoolsWorkerFollow(cmd, poolName)
	}

	return runPoolsWorkerList(cmd, poolName)
}

func runPoolsWorkerList(cmd *cobra.Command, poolName string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+workspaceID+"/pools/"+poolName)
	if err != nil {
		return fmt.Errorf("pool '%s' not found", poolName)
	}

	workers, _ := data["workers"].(map[string]any)

	if isOutput("json") {
		return outputJSON(workers)
	}

	for _, line := range renderWorkerLines(data) {
		fmt.Println(line)
	}
	return nil
}

func runPoolsWorkerFollow(cmd *cobra.Command, poolName string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	apiClient, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), apiClient, workspace)
	if err != nil {
		return err
	}

	token, err := resolveToken()
	if err != nil {
		return err
	}

	return watchTopics(cmd.Context(), getHost(), isSecure(), token,
		[]string{"workspaces/" + workspaceID + "/pools/" + poolName},
		func(data []map[string]any) []string {
			if data[0] == nil {
				return nil
			}
			return renderWorkerLines(data[0])
		},
	)
}

type workerRow struct {
	id      string
	status  string
	error   string
	ts      int64
	version int
}

func buildWorkerRows(workers map[string]any) []workerRow {
	var rows []workerRow
	for id, raw := range workers {
		w, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		status, errMsg, ts := workerStatus(w)
		// What the launcher last said of one that's still going (what its
		// pod is waiting on, say), where there's no error to show.
		if errMsg == "" && getFloat64(w, "deactivatedAt") == 0 {
			errMsg = firstLine(getString(w, "detail"), 100)
		}
		rows = append(rows, workerRow{id: id, status: status, error: errMsg, ts: ts, version: int(getFloat64(w, "poolVersion"))})
	}
	// Sort by timestamp descending (most recent first)
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].ts > rows[j].ts
	})
	return rows
}

func renderWorkerLines(data map[string]any) []string {
	workers, _ := data["workers"].(map[string]any)
	if workers == nil {
		return []string{colorDim + "No workers." + colorReset}
	}

	rows := buildWorkerRows(workers)

	if len(rows) == 0 {
		return []string{colorDim + "No workers." + colorReset}
	}

	var lines []string
	for _, r := range rows {
		ts := colorDim + formatMillis(r.ts) + colorReset
		statusStr := formatWorkerStatus(r.status)
		// The version of the pool it was launched from, which tells those from
		// before a change from those since.
		id := r.id
		if r.version > 0 {
			id += fmt.Sprintf("  v%d", r.version)
		}
		line := fmt.Sprintf("%s  %s  %s", ts, id, statusStr)
		if r.error != "" {
			line += "  " + r.error
		}
		lines = append(lines, line)
	}
	return lines
}

func workerStatus(w map[string]any) (status, errMsg string, ts int64) {
	startingAt := getFloat64(w, "startingAt")
	startedAt := getFloat64(w, "startedAt")
	deactivatedAt := getFloat64(w, "deactivatedAt")
	stoppingAt := getFloat64(w, "stoppingAt")
	startError, _ := w["startError"].(string)
	workerError, _ := w["error"].(string)
	connected, _ := w["connected"].(bool)

	if deactivatedAt > 0 {
		ts = int64(deactivatedAt)
		if workerError != "" {
			return "failed", workerError, ts
		}
		if startError != "" {
			return "failed", startError, ts
		}
		return "stopped", "", ts
	}
	if stoppingAt > 0 {
		return "stopping", "", int64(stoppingAt)
	}
	if startedAt > 0 {
		ts = int64(startedAt)
		// Taken out of service: given nothing more, and stopped once it's done.
		if state, _ := w["state"].(string); state == "draining" {
			return "draining", "", ts
		}
		if connected {
			return "running", "", ts
		}
		return "started", "", ts
	}
	if startError != "" {
		return "failed", startError, int64(startingAt)
	}
	if startingAt > 0 {
		return "starting", "", int64(startingAt)
	}
	return "unknown", "", 0
}

func formatWorkerStatus(status string) string {
	switch status {
	case "running":
		return colorGreen + "◆ Running" + colorReset
	case "started":
		return colorBlue + "◆ Started" + colorReset
	case "starting":
		return colorDim + "◇ Starting" + colorReset
	case "draining":
		return colorYellow + "◆ Draining" + colorReset
	case "stopping":
		return colorYellow + "◆ Stopping" + colorReset
	case "stopped":
		return colorDim + "◇ Stopped" + colorReset
	case "failed":
		return colorRed + "✗ Failed" + colorReset
	default:
		return colorDim + "◇ Unknown" + colorReset
	}
}

func runPoolsWorkerDetail(cmd *cobra.Command, poolName, workerID string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+workspaceID+"/pools/"+poolName)
	if err != nil {
		return fmt.Errorf("pool '%s' not found", poolName)
	}

	workers, _ := data["workers"].(map[string]any)
	if workers == nil {
		return fmt.Errorf("worker '%s' not found", workerID)
	}

	w, ok := workers[workerID].(map[string]any)
	if !ok {
		return fmt.Errorf("worker '%s' not found", workerID)
	}

	if isOutput("json") {
		return outputJSON(w)
	}

	// Text output
	status, errMsg, _ := workerStatus(w)
	statusLine := formatWorkerStatus(status)
	if errMsg != "" {
		statusLine += "  " + errMsg
	}
	fmt.Printf("Status:         %s\n", statusLine)

	if v := getFloat64(w, "startingAt"); v > 0 {
		fmt.Printf("Starting at:    %s\n", formatMillis(int64(v)))
	}
	if v := getFloat64(w, "startedAt"); v > 0 {
		fmt.Printf("Started at:     %s\n", formatMillis(int64(v)))
	}
	if v := getFloat64(w, "stoppingAt"); v > 0 {
		fmt.Printf("Stopping at:    %s\n", formatMillis(int64(v)))
	}
	if v := getFloat64(w, "stoppedAt"); v > 0 {
		fmt.Printf("Stopped at:     %s\n", formatMillis(int64(v)))
	}
	if v := getFloat64(w, "deactivatedAt"); v > 0 {
		fmt.Printf("Deactivated at: %s\n", formatMillis(int64(v)))
	}
	if connected, ok := w["connected"].(bool); ok {
		fmt.Printf("Connected:      %v\n", connected)
	}
	if version := getFloat64(w, "poolVersion"); version > 0 {
		fmt.Printf("Pool version:   %d\n", int(version))
	}
	if session := getString(w, "sessionId"); session != "" {
		fmt.Printf("Session:        %s\n", session)
	}
	if executions, ok := w["executions"].(float64); ok {
		fmt.Printf("Executions:     %d\n", int(executions))
	}
	if detail := getString(w, "detail"); detail != "" {
		fmt.Printf("Detail:         %s\n", detail)
	}

	if logs, _ := w["logs"].(string); logs != "" {
		fmt.Printf("\nLogs:\n%s%s%s\n", colorDim, logs, colorReset)
	}

	return nil
}

// firstLine is the first line of some text, cut to a length that fits a row.
func firstLine(text string, max int) string {
	line, _, _ := strings.Cut(text, "\n")
	if runes := []rune(line); len(runes) > max {
		return string(runes[:max-1]) + "…"
	}
	return line
}

func formatMillis(ms int64) string {
	t := time.Unix(ms/1000, (ms%1000)*int64(time.Millisecond)).UTC()
	return t.Format("2006-01-02 15:04:05 UTC")
}

func getFloat64(m map[string]any, key string) float64 {
	if v, ok := m[key]; ok {
		if f, ok := v.(float64); ok {
			return f
		}
	}
	return 0
}

func getStringSlice(m map[string]any, key string) []string {
	v, ok := m[key]
	if !ok {
		return nil
	}
	if arr, ok := v.([]any); ok {
		result := make([]string, 0, len(arr))
		for _, item := range arr {
			if s, ok := item.(string); ok {
				result = append(result, s)
			}
		}
		return result
	}
	return nil
}

// pools create

var poolsCreateCmd = &cobra.Command{
	Use:   "create <name>",
	Short: "Create a pool",
	Long: `Create a new pool with the specified launcher type and configuration.

Use --type to specify the launcher type (kubernetes, docker, process, ecs, or
lambda).
Use --set to set field values. Values are parsed as JSON if valid, otherwise
treated as strings.

Use --from in place of --type to make it from another pool, as that one is, or
as it was at one of its versions (see 'pools versions'), with --set and --unset
for what's to be different. The other pool can be one that's been deleted, by
a version it had.

Examples:
  coflux pools create my-pool --type kubernetes --set image=foo:latest --set namespace=default
  coflux pools create my-pool --type docker --set image=myapp:v1 --modules mod1,mod2
  coflux pools create my-pool --type process --set directory=/app --set concurrency=5
  coflux pools create my-pool --type ecs --set cluster=workers --set taskDefinition=myapp --set region=eu-west-2 --set subnets=subnet-1
  coflux pools create my-pool --type lambda --set function=coflux-worker --set region=eu-west-2
  coflux pools create my-pool --type ecs ... --set launchPolicy=demand --set maxWorkers=20
  coflux pools create staging --from my-pool --set image=myapp:staging --unset maxWorkers
  coflux pools create my-pool-v7 --from my-pool@7`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsCreate,
}

// pools update

var poolsUpdateCmd = &cobra.Command{
	Use:   "update <name>",
	Short: "Update a pool",
	Long: `Update an existing pool's configuration.

Use --set to set field values and --unset to clear them. Values are parsed as
JSON if valid, otherwise treated as strings.

Examples:
  coflux pools update my-pool --set image=foo:latest
  coflux pools update my-pool --set insecure=true --set concurrency=5
  coflux pools update my-pool --set env.MY_VAR=hello --unset env.OLD_VAR
  coflux pools update my-pool --unset imagePullPolicy
  coflux pools update my-pool --modules mod1,mod2`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsUpdate,
}

func init() {
	// pools create flags
	poolsCreateCmd.Flags().String("type", "", "Launcher type (kubernetes, docker, process, ecs, lambda)")
	poolsCreateCmd.Flags().String("from", "", "A pool to make it from, as <name> or <name>@<version>, in place of --type")
	poolsCreateCmd.Flags().StringArray("unset", nil, "With --from, a field to leave unset")
	poolsCreateCmd.MarkFlagsOneRequired("type", "from")
	poolsCreateCmd.MarkFlagsMutuallyExclusive("type", "from")
	poolsCreateCmd.Flags().StringArray("set", nil, "Set a field value (key=value)")
	poolsCreateCmd.Flags().StringSliceP("modules", "m", nil, "Modules to be hosted (a name covers its submodules; default: all)")
	poolsCreateCmd.Flags().StringSlice("provides", nil, "Features that workers provide")
	poolsCreateCmd.Flags().StringSlice("accepts", nil, "Tags that executions must have")
	poolsCreateCmd.Flags().Bool("no-check", false, "Save it without asking its launcher whether it could launch")

	// pools update flags
	poolsUpdateCmd.Flags().StringArray("set", nil, "Set a field value (key=value)")
	poolsUpdateCmd.Flags().StringArray("unset", nil, "Unset a field")
	poolsUpdateCmd.Flags().StringSliceP("modules", "m", nil, "Modules to be hosted (a name covers its submodules; --unset modules for all)")
	poolsUpdateCmd.Flags().StringSlice("provides", nil, "Features that workers provide")
	poolsUpdateCmd.Flags().StringSlice("accepts", nil, "Tags that executions must have")
	poolsUpdateCmd.Flags().Bool("no-provides", false, "Clear provides")
	poolsUpdateCmd.Flags().Bool("no-accepts", false, "Clear accepts")
	poolsUpdateCmd.Flags().Bool("no-check", false, "Save it without asking its launcher whether it could launch")
}

// parseSetValue parses the value part of a --set flag.
// Tries JSON parsing first, falls back to string.
func parseSetValue(s string) any {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err == nil {
		return v
	}
	return s
}

// poolTopLevelFields lists field names that are pool-level (not launcher-level).
var poolTopLevelFields = map[string]bool{
	"modules":       true,
	"provides":      true,
	"accepts":       true,
	"idleTimeoutMs": true,
	"launchPolicy":  true,
	"maxWorkers":    true,
	"maxExecutions": true,
	"maxDurationMs": true,
}

// durationFields maps the name a duration is written under - on --set,
// --unset, and in an exported config - to the API field carrying it. The
// written name has no unit suffix because the written value is a duration
// ("5m"), not a count of anything; the suffix belongs on the integer the
// API is handed.
var durationFields = map[string]string{
	"idleTimeout": "idleTimeoutMs",
	"maxDuration": "maxDurationMs",
}

// parseDurationMs parses a duration string into milliseconds. A bare
// number is rejected: the pool idle timeout was briefly a count of
// seconds, and reading "300" as 300ms would be a silent thousandfold
// change.
func parseDurationMs(value string) (int64, error) {
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid duration %q (expected e.g. \"30s\", \"5m\")", value)
	}
	if duration < 0 {
		return 0, fmt.Errorf("duration %q must not be negative", value)
	}
	return duration.Milliseconds(), nil
}

// formatDurationMs renders milliseconds as the shortest duration string
// that parses back to the same value. time.Duration's own String() pads
// with zero components ("5m0s"), which is noise in an exported config.
func formatDurationMs(ms int64) string {
	if ms == 0 {
		return "0s"
	}
	formatted := (time.Duration(ms) * time.Millisecond).String()
	for _, suffix := range []string{"h0m0s", "m0s"} {
		if strings.HasSuffix(formatted, suffix) {
			return strings.TrimSuffix(formatted, suffix[1:])
		}
	}
	return formatted
}

// launcherFields lists valid launcher field names.
var launcherFields = map[string]bool{
	"image": true, "dockerHost": true, "networkMode": true, "directory": true,
	"namespace": true, "serviceAccount": true, "apiServer": true,
	"tokenSecret": true, "caCert": true, "insecure": true,
	"imagePullPolicy": true, "nodeSelector": true, "tolerations": true,
	"imagePullSecrets": true, "hostAliases": true, "resources": true,
	"labels": true, "annotations": true, "activeDeadlineSeconds": true,
	"volumes": true, "volumeMounts": true,
	"cluster": true, "taskDefinition": true, "region": true,
	"containerName": true, "launchType": true, "capacityProvider": true,
	"subnets": true, "securityGroups": true, "assignPublicIp": true,
	"platformVersion": true, "credentialsSecrets": true, "roleArn": true,
	"roleExternalId": true, "endpoint": true,
	"function": true, "qualifier": true,
	"engineHost": true, "engineSecure": true, "adapter": true,
	"concurrency": true, "env": true, "envSecrets": true,
}

// legacyLauncherFields maps launcher fields' old names to their new ones.
// The old names are still accepted, and the new name wins if both are given.
var legacyLauncherFields = map[string]string{
	"serverHost":   "engineHost",
	"serverSecure": "engineSecure",
}

// renameLegacyLauncherFields replaces old launcher field names in place.
func renameLegacyLauncherFields(launcher map[string]any) {
	for old, name := range legacyLauncherFields {
		value, ok := launcher[old]
		if !ok {
			continue
		}
		if _, given := launcher[name]; !given {
			launcher[name] = value
		}
		delete(launcher, old)
	}
}

// mapSubkeyFields lists launcher fields that support dotted sub-key access
// (e.g. labels.team=ml, annotations.prometheus.io/scrape=true).
var mapSubkeyFields = map[string]bool{
	"env":                true,
	"envSecrets":         true,
	"credentialsSecrets": true,
	"labels":             true,
	"annotations":        true,
	"nodeSelector":       true,
	"resources":          true,
}

// nestedSubkeyFields lists those whose sub-keys are paths in turn
// (resources.limits.memory). The others' are names, which can have dots of
// their own (annotations.prometheus.io/scrape).
var nestedSubkeyFields = map[string]bool{
	"resources": true,
}

// isValidFieldName checks if a field name (possibly with dotted prefix) is valid.
func isValidFieldName(name string) bool {
	if poolTopLevelFields[name] || launcherFields[name] {
		return true
	}
	if _, ok := durationFields[name]; ok {
		return true
	}
	if base, _, ok := strings.Cut(name, "."); ok {
		return mapSubkeyFields[base]
	}
	return false
}

// poolFieldOp represents a single set or unset operation.
type poolFieldOp struct {
	action string // "set" or "unset"
	key    string
	value  any // only for "set"
}

// collectFieldOps builds the list of field operations from the parsed
// flags: the convenience flags (--modules, --provides, --accepts) and
// --set first, then --unset and the --no-* flags, so a field named by
// both ends up unset however it was ordered on the command line.
//
// Taking the order from os.Args instead would look more faithful, but it
// only sees the flag spellings the scan anticipates - a shorthand, or a
// form it doesn't recognise, is silently dropped - and order only decides
// anything for contradictory operations on one field.
func collectFieldOps(cmd *cobra.Command) ([]poolFieldOp, error) {
	var ops []poolFieldOp

	if cmd.Flags().Changed("modules") {
		values, _ := cmd.Flags().GetStringSlice("modules")
		ops = append(ops, poolFieldOp{action: "set", key: "modules", value: toAnySlice(values)})
	}

	if cmd.Flags().Changed("provides") {
		values, _ := cmd.Flags().GetStringSlice("provides")
		ops = append(ops, poolFieldOp{action: "set", key: "provides", value: parseProvides(values)})
	}

	if cmd.Flags().Changed("accepts") {
		values, _ := cmd.Flags().GetStringSlice("accepts")
		ops = append(ops, poolFieldOp{action: "set", key: "accepts", value: parseProvides(values)})
	}

	setValues, _ := cmd.Flags().GetStringArray("set")
	setKeys := make(map[string]bool, len(setValues))
	for _, kv := range setValues {
		key, _, _ := strings.Cut(kv, "=")
		setKeys[key] = true
	}
	for _, kv := range setValues {
		key, val, hasVal := strings.Cut(kv, "=")
		if !hasVal {
			return nil, fmt.Errorf("invalid --set value %q: must be key=value", kv)
		}
		if name, ok := legacyLauncherFields[key]; ok {
			if setKeys[name] {
				continue
			}
			key = name
		}
		if !isValidFieldName(key) {
			return nil, fmt.Errorf("unknown field %q", key)
		}
		if field, ok := durationFields[key]; ok {
			ms, err := parseDurationMs(val)
			if err != nil {
				return nil, fmt.Errorf("--set %s: %w", key, err)
			}
			ops = append(ops, poolFieldOp{action: "set", key: field, value: ms})
			continue
		}
		// A variable or a label is text whatever it looks like: PORT=8080 is
		// "8080", and scrape=true is "true".
		if base, _, ok := strings.Cut(key, "."); ok && mapSubkeyFields[base] && !nestedSubkeyFields[base] {
			ops = append(ops, poolFieldOp{action: "set", key: key, value: val})
			continue
		}
		ops = append(ops, poolFieldOp{action: "set", key: key, value: parseSetValue(val)})
	}

	unsetValues, _ := cmd.Flags().GetStringArray("unset")
	for _, key := range unsetValues {
		if name, ok := legacyLauncherFields[key]; ok {
			key = name
		}
		if !isValidFieldName(key) {
			return nil, fmt.Errorf("unknown field %q", key)
		}
		if field, ok := durationFields[key]; ok {
			key = field
		}
		ops = append(ops, poolFieldOp{action: "unset", key: key})
	}

	if boolFlag(cmd, "no-provides") {
		ops = append(ops, poolFieldOp{action: "unset", key: "provides"})
	}

	if boolFlag(cmd, "no-accepts") {
		ops = append(ops, poolFieldOp{action: "unset", key: "accepts"})
	}

	return ops, nil
}

// boolFlag reads a bool flag that a given command may not define.
func boolFlag(cmd *cobra.Command, name string) bool {
	value, err := cmd.Flags().GetBool(name)
	return err == nil && value
}

// toAnySlice converts []string to []any for JSON serialization.
func toAnySlice(ss []string) []any {
	result := make([]any, len(ss))
	for i, s := range ss {
		result[i] = s
	}
	return result
}

// applyOps applies field operations to build pool and launcher maps.
// Returns the pool map (which may contain a "launcher" sub-map).
func applyOps(ops []poolFieldOp, includeLauncher bool) map[string]any {
	pool := make(map[string]any)
	launcher := make(map[string]any)
	hasLauncher := false

	for _, op := range ops {
		base, sub, hasSub := strings.Cut(op.key, ".")

		if poolTopLevelFields[op.key] {
			// Pool-level field
			if op.action == "set" {
				pool[op.key] = op.value
			} else {
				pool[op.key] = nil
			}
		} else if hasSub && mapSubkeyFields[base] {
			// Dotted sub-key (e.g. env.KEY, labels.team, resources.cpu)
			hasLauncher = true
			m, ok := launcher[base].(map[string]any)
			if !ok {
				m = make(map[string]any)
			}
			launcher[base] = m
			if nestedSubkeyFields[base] {
				path := strings.Split(sub, ".")
				for _, part := range path[:len(path)-1] {
					next, ok := m[part].(map[string]any)
					if !ok {
						next = make(map[string]any)
						m[part] = next
					}
					m = next
				}
				sub = path[len(path)-1]
			}
			if op.action == "set" {
				m[sub] = op.value
			} else {
				m[sub] = nil
			}
		} else {
			// Launcher-level field
			hasLauncher = true
			if op.action == "set" {
				launcher[op.key] = op.value
			} else {
				launcher[op.key] = nil
			}
		}
	}

	if hasLauncher && includeLauncher {
		pool["launcher"] = launcher
	}

	return pool
}

func runPoolsCreate(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := ensureWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	launcherType, _ := cmd.Flags().GetString("type")

	// Collect and validate field operations
	ops, err := collectFieldOps(cmd)
	if err != nil {
		return err
	}

	// From another pool, what's given is how it's to differ.
	if from, _ := cmd.Flags().GetString("from"); from != "" {
		source, version, err := splitPoolVersion(from)
		if err != nil {
			return err
		}
		warnings, err := client.CreatePoolFrom(cmd.Context(), workspaceID, name, source, version, applyOps(ops, true), checkFlag(cmd))
		if err := savedPools(warnings, err); err != nil {
			// (The engine says it's the pool to make it from that isn't there.)
			switch {
			case strings.HasPrefix(err.Error(), "not_found") && version > 0:
				return fmt.Errorf("pool '%s' has no version %d", source, version)
			case strings.HasPrefix(err.Error(), "not_found"):
				return fmt.Errorf("pool '%s' not found", source)
			case err.Error() == "version_deleted":
				return fmt.Errorf("pool '%s' was deleted at version %d", source, version)
			}
			return err
		}
		fmt.Printf("Created pool '%s', from '%s'.\n", name, from)
		return nil
	}
	if unset, _ := cmd.Flags().GetStringArray("unset"); len(unset) > 0 {
		return fmt.Errorf("--unset is for a pool made from another (--from)")
	}

	// Build the pool definition
	pool := applyOps(ops, true)

	// Ensure launcher exists and set type
	launcher, ok := pool["launcher"].(map[string]any)
	if !ok {
		launcher = make(map[string]any)
	}
	launcher["type"] = launcherType
	pool["launcher"] = launcher

	if err := savedPools(client.CreatePool(cmd.Context(), workspaceID, name, pool, checkFlag(cmd))); err != nil {
		return err
	}

	fmt.Printf("Created pool '%s'.\n", name)
	return nil
}

func runPoolsUpdate(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := ensureWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	// Collect and validate field operations
	ops, err := collectFieldOps(cmd)
	if err != nil {
		return err
	}

	if len(ops) == 0 {
		return fmt.Errorf("no changes specified; use --set, --unset, or convenience flags")
	}

	// Build the patch (only includes fields that were explicitly set/unset)
	pool := applyOps(ops, true)

	if err := savedPools(client.UpdatePool(cmd.Context(), workspaceID, name, pool, checkFlag(cmd))); err != nil {
		return err
	}

	fmt.Printf("Updated pool '%s'.\n", name)
	return nil
}

// Ensure pflag is used (for the import).
var _ pflag.Value

// pools delete
var poolsDeleteCmd = &cobra.Command{
	Use:   "delete <name>",
	Short: "Delete a pool",
	Args:  cobra.ExactArgs(1),
	RunE:  runPoolsDelete,
}

func runPoolsDelete(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if _, err := client.UpdatePool(cmd.Context(), workspaceID, name, nil, true); err != nil {
		return err
	}

	fmt.Printf("Deleted pool '%s'.\n", name)
	return nil
}

// pools disable
var poolsDisableCmd = &cobra.Command{
	Use:   "disable <name>",
	Short: "Disable a pool",
	Long:  `Disable a pool. New executions won't be assigned to this pool's workers, and no new workers will be launched. Existing workers will drain.`,
	Args:  cobra.ExactArgs(1),
	RunE:  runPoolsDisable,
}

func runPoolsDisable(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if err := client.DisablePool(cmd.Context(), workspaceID, name); err != nil {
		return err
	}

	fmt.Printf("Disabled pool '%s'.\n", name)
	return nil
}

// pools restart
var poolsRestartCmd = &cobra.Command{
	Use:   "restart <name>",
	Short: "Replace a pool's workers",
	Long: `Replace a pool's workers. Each is given no more work and stopped once it has
finished what it's running, and others are launched as there's work for them.

Changing what a pool's workers are started with (its launcher, modules, provides
or accepts) does this by itself. Use it when that has changed somewhere the pool
doesn't say: a new image behind the same tag, a new revision of an ECS task
definition, or new code for a Lambda function.`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsRestart,
}

func runPoolsRestart(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if err := client.RestartPool(cmd.Context(), workspaceID, name); err != nil {
		return err
	}

	fmt.Printf("Restarted pool '%s'.\n", name)
	return nil
}

// pools enable
var poolsEnableCmd = &cobra.Command{
	Use:   "enable <name>",
	Short: "Enable a pool",
	Long: `Enable a previously disabled pool. The pool will resume accepting new executions and launching workers.

The pool's launcher is asked first whether it could launch a worker, and the
pool is left disabled if it couldn't (see 'pools check'). Use --no-check to
enable it anyway.`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsEnable,
}

func init() {
	poolsEnableCmd.Flags().Bool("no-check", false, "Save it without asking its launcher whether it could launch")
}

// checkFlag is whether a save is to be checked: it is unless --no-check.
func checkFlag(cmd *cobra.Command) bool {
	skip, _ := cmd.Flags().GetBool("no-check")
	return !skip
}

// savedPools reports on a save of pools. One that was refused because a pool
// wouldn't launch says how to make it anyway, and one made without a
// launcher having been asked says so, as a warning.
func savedPools(warnings []api.PoolSaveWarning, err error) error {
	var wont *api.PoolsWontLaunch
	if errors.As(err, &wont) {
		return fmt.Errorf("%w\nNothing was changed. Use --no-check to save it anyway.", err)
	}
	if err != nil {
		return err
	}
	for _, warning := range warnings {
		reason := ""
		if warning.Error != "" {
			reason = " (" + warning.Error
			if warning.Detail != "" {
				reason += ": " + warning.Detail
			}
			reason += ")"
		}
		fmt.Fprintf(os.Stderr, "warning: pool '%s' wasn't checked: its launcher couldn't be asked%s\n", warning.Pool, reason)
	}
	return nil
}

func runPoolsEnable(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if err := savedPools(client.EnablePool(cmd.Context(), workspaceID, name, checkFlag(cmd))); err != nil {
		return err
	}

	fmt.Printf("Enabled pool '%s'.\n", name)
	return nil
}

// pools drain, pools undrain
var poolsDrainCmd = &cobra.Command{
	Use:   "drain <pool> <worker-id>",
	Short: "Drain one of a pool's workers",
	Long: `Drain one of a pool's workers: it's given no more work, and once it has finished
what it's running, it's asked to stop. The pool launches another worker if
there's work waiting for one.

Until the worker has been asked to stop, 'pools undrain' puts it back into service.
Worker IDs are listed by 'pools workers'.`,
	Args: cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runPoolsChangeWorker(cmd, args, (*api.Client).DrainWorker, "Draining")
	},
}

var poolsUndrainCmd = &cobra.Command{
	Use:   "undrain <pool> <worker-id>",
	Short: "Put a drained worker back into service",
	Long: `Put a drained worker back into service, so that it takes work again.

A worker that has already been asked to stop (having finished what it was
running) can't be undrained, nor can one that was drained because its pool
changed, was restarted or was deleted.`,
	Args: cobra.ExactArgs(2),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runPoolsChangeWorker(cmd, args, (*api.Client).UndrainWorker, "Undrained")
	},
}

func runPoolsChangeWorker(
	cmd *cobra.Command,
	args []string,
	change func(*api.Client, context.Context, string, string, string) error,
	done string,
) error {
	pool, worker := args[0], args[1]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	if err := change(client, cmd.Context(), workspaceID, pool, worker); err != nil {
		return err
	}

	fmt.Printf("%s worker '%s' of pool '%s'.\n", done, worker, pool)
	return nil
}

// pools check
var poolsCheckCmd = &cobra.Command{
	Use:   "check <name>",
	Short: "Check that a pool can launch workers",
	Long: `Check that a pool can launch workers, without launching one.

The engine asks the pool's launcher only what it can without starting anything:
that its secrets resolve and its credentials work, and that the task definition,
function, image or directory it names is there. A Kubernetes pool's job is
created as a dry run, which the cluster checks as it would a real one.

Exits with an error if a launch would fail.`,
	Args: cobra.ExactArgs(1),
	RunE: runPoolsCheck,
}

// What the engine's check warnings mean. Anything not listed is printed by
// its code.
var poolCheckWarnings = map[string]string{
	"pool_disabled":     "The pool is disabled, so it won't launch anything.",
	"engine_host_local": "Workers will connect to %s, which they can't reach from where they run. Set the pool's engineHost.",
}

func runPoolsCheck(cmd *cobra.Command, args []string) error {
	name := args[0]

	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	check, err := client.CheckPool(cmd.Context(), workspaceID, name)
	if err != nil {
		return err
	}

	if isOutput("json") {
		if err := outputJSON(check); err != nil {
			return err
		}
	} else {
		for _, line := range poolCheckLines(name, check) {
			fmt.Println(line)
		}
	}
	// What was wrong has been said, in the output.
	if !check.OK {
		return exitStatus(1)
	}
	return nil
}

func poolCheckLines(name string, check *api.PoolCheck) []string {
	var lines []string
	if check.OK {
		lines = append(lines, fmt.Sprintf("%s✓%s Pool '%s' can launch workers.", colorGreen, colorReset, name))
	} else {
		lines = append(lines, fmt.Sprintf("%s✗%s Pool '%s' can't launch workers: %s", colorRed, colorReset, name, check.Error))
	}
	if check.Detail != "" {
		for _, line := range strings.Split(check.Detail, "\n") {
			lines = append(lines, "  "+line)
		}
	}
	for _, warning := range check.Warnings {
		text, ok := poolCheckWarnings[warning.Code]
		switch {
		case !ok:
			text = warning.Code
			if warning.Detail != "" {
				text += ": " + warning.Detail
			}
		case strings.Contains(text, "%s"):
			text = fmt.Sprintf(text, warning.Detail)
		}
		lines = append(lines, fmt.Sprintf("%s!%s %s", colorYellow, colorReset, text))
	}
	return lines
}

// pools export

var poolsExportOutput string
var poolsExportOnly []string

var poolsExportCmd = &cobra.Command{
	Use:   "export",
	Short: "Export pool configuration",
	Args:  noArgs,
	Long: `Export all pool configurations for the workspace as TOML. Writes to stdout by default.

Pools refer to secrets by name, so an export never contains a secret's value.
Importing it elsewhere needs the same secrets to exist there.`,
	RunE: runPoolsExport,
}

func init() {
	poolsExportCmd.Flags().StringVarP(&poolsExportOutput, "output", "o", "", "Output file (default: stdout)")
	poolsExportCmd.Flags().StringSliceVar(&poolsExportOnly, "only", nil, "Export only named pools (one named as <name>@<version> is as it was at that version)")
}

func runPoolsExport(cmd *cobra.Command, args []string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	result, err := client.GetPoolConfigs(cmd.Context(), workspaceID)
	if err != nil {
		return err
	}

	pools := result.Pools

	// Filter by --only if specified
	if len(poolsExportOnly) > 0 {
		onlySet := make(map[string]bool)
		for _, only := range poolsExportOnly {
			name, version, err := splitPoolVersion(only)
			if err != nil {
				return err
			}
			onlySet[name] = true
			// One named with a version is as it was then, whatever it is now.
			if version > 0 {
				pool, err := poolAtVersion(cmd.Context(), client, workspaceID, name, version)
				if err != nil {
					return err
				}
				pools[name] = exportedPool(pool)
			}
		}
		for name := range pools {
			if !onlySet[name] {
				delete(pools, name)
			}
		}
	}

	tomlPools := make(map[string]any)
	for name, pool := range pools {
		tomlPools[name] = apiPoolToTOML(pool)
	}

	var buf bytes.Buffer
	encoder := toml.NewEncoder(&buf)
	encoder.Indent = ""
	if err := encoder.Encode(tomlPools); err != nil {
		return fmt.Errorf("failed to encode TOML: %w", err)
	}

	if poolsExportOutput != "" {
		if err := os.WriteFile(poolsExportOutput, buf.Bytes(), 0644); err != nil {
			return fmt.Errorf("failed to write file: %w", err)
		}
		fmt.Fprintf(os.Stderr, "Exported %d pool(s) to %s\n", len(pools), poolsExportOutput)
	} else {
		fmt.Print(buf.String())
	}

	return nil
}

// pools import

var (
	poolsImportDryRun bool
	poolsImportYes    bool
	poolsImportOnly   []string
)

var poolsImportCmd = &cobra.Command{
	Use:   "import [file]",
	Short: "Import pool configuration",
	Long: `Import pool configuration from a TOML file (or stdin if no file is given).

This is a declarative operation: pools in the file are created or updated,
and pools not in the file are deleted. Use --only to restrict the scope
to specific pools.

Examples:
  coflux pools import pools.toml
  coflux pools import pools.toml --dry-run
  coflux pools import pools.toml --yes
  coflux pools import pools.toml --only gpu-workers,batch
  cat pools.toml | coflux pools import --yes`,
	Args: cobra.MaximumNArgs(1),
	RunE: runPoolsImport,
}

func init() {
	poolsImportCmd.Flags().BoolVar(&poolsImportDryRun, "dry-run", false, "Show changes without applying")
	poolsImportCmd.Flags().BoolVar(&poolsImportYes, "yes", false, "Skip confirmation prompt")
	poolsImportCmd.Flags().StringSliceVar(&poolsImportOnly, "only", nil, "Only apply changes to named pools")
	poolsImportCmd.Flags().Bool("no-check", false, "Save them without asking their launchers whether they could launch")
}

func runPoolsImport(cmd *cobra.Command, args []string) error {
	// Determine source: positional arg or stdin
	fromStdin := len(args) == 0
	if fromStdin && !poolsImportYes && !poolsImportDryRun {
		return fmt.Errorf("--yes or --dry-run is required when reading from stdin")
	}

	// Read TOML file
	var tomlData []byte
	var err error
	if fromStdin {
		tomlData, err = io.ReadAll(os.Stdin)
	} else {
		tomlData, err = os.ReadFile(args[0])
	}
	if err != nil {
		return fmt.Errorf("failed to read file: %w", err)
	}

	var raw map[string]any
	if err := toml.Unmarshal(tomlData, &raw); err != nil {
		return fmt.Errorf("failed to parse TOML: %w", err)
	}
	// Support legacy format with top-level "pools" key
	if pools, ok := raw["pools"]; ok {
		if poolsMap, ok := pools.(map[string]any); ok {
			raw = poolsMap
		}
	}

	// Convert TOML pools to API format
	desiredPools := make(map[string]map[string]any)
	for name, raw := range raw {
		pool, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid pool configuration for '%s'", name)
		}
		converted, err := tomlPoolToAPI(pool)
		if err != nil {
			return fmt.Errorf("invalid pool configuration for '%s': %w", name, err)
		}
		desiredPools[name] = converted
	}

	// Connect and get current state
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	workspaceID, err := resolveWorkspaceID(cmd.Context(), client, workspace)
	if err != nil {
		return err
	}

	// Out-of-scope pools are merged into the update below, so this needs
	// the full current configuration.
	result, err := client.GetPoolConfigs(cmd.Context(), workspaceID)
	if err != nil {
		return err
	}

	currentPools := result.Pools

	// Apply --only scoping: merge desired (for named pools) with current (for everything else)
	if len(poolsImportOnly) > 0 {
		onlySet := make(map[string]bool)
		for _, name := range poolsImportOnly {
			onlySet[name] = true
		}

		merged := make(map[string]map[string]any)
		// Keep all current pools that are out of scope
		for name, pool := range currentPools {
			if !onlySet[name] {
				merged[name] = pool
			}
		}
		// Add desired pools that are in scope
		for name, pool := range desiredPools {
			if onlySet[name] {
				merged[name] = pool
			}
		}
		desiredPools = merged
	}

	// Compute and display diff
	changes := computePoolChanges(currentPools, desiredPools)

	if len(changes) == 0 {
		fmt.Println("No changes.")
		return nil
	}

	printPoolChanges(changes, currentPools, desiredPools)

	if poolsImportDryRun {
		return nil
	}

	// Confirm
	if !poolsImportYes {
		fmt.Print("\nApply these changes? [y/N] ")
		reader := bufio.NewReader(os.Stdin)
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		line = strings.TrimSpace(strings.ToLower(line))
		if line != "y" && line != "yes" {
			fmt.Println("Cancelled.")
			return nil
		}
	}

	// Apply
	if err := savedPools(client.UpdatePools(cmd.Context(), workspaceID, desiredPools, result.ETag, checkFlag(cmd))); err != nil {
		if errors.Is(err, api.ErrConflict) {
			return fmt.Errorf("pool configuration has changed since plan was generated, re-run to see updated plan")
		}
		return err
	}

	// Summarize
	var created, updated, deleted, replaced int
	for _, c := range changes {
		switch c.action {
		case "create":
			created++
		case "update":
			updated++
		case "delete":
			deleted++
		case "replace":
			replaced++
		}
	}

	var parts []string
	if created > 0 {
		parts = append(parts, fmt.Sprintf("%d created", created))
	}
	if updated > 0 {
		parts = append(parts, fmt.Sprintf("%d updated", updated))
	}
	if replaced > 0 {
		parts = append(parts, fmt.Sprintf("%d replaced", replaced))
	}
	if deleted > 0 {
		parts = append(parts, fmt.Sprintf("%d deleted", deleted))
	}
	fmt.Printf("Applied: %s.\n", strings.Join(parts, ", "))

	return nil
}

// Helper functions

func encodeProvides(provides any) string {
	return tags.FromJSON(provides).Format()
}

func printEngineHost(launcher map[string]any) {
	launcher = maps.Clone(launcher)
	renameLegacyLauncherFields(launcher)
	engineHost := getString(launcher, "engineHost")
	engineSecure, hasSecure := launcher["engineSecure"].(bool)
	if engineHost == "" && !hasSecure {
		return
	}
	host := engineHost
	if host == "" {
		host = "(default)"
	}
	if hasSecure {
		protocol := "http"
		if engineSecure {
			protocol = "https"
		}
		fmt.Printf("Engine host: %s (%s)\n", host, protocol)
	} else {
		fmt.Printf("Engine host: %s\n", host)
	}
}

func parseProvides(args []string) tags.Set {
	return tags.Parse(args)
}

// TOML <-> API conversion

// inlineMap is a map that encodes as a TOML inline table.
type inlineMap struct {
	m map[string]any
}

func (im inlineMap) MarshalTOML() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	keys := make([]string, 0, len(im.m))
	for k := range im.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for i, k := range keys {
		if i > 0 {
			buf.WriteString(", ")
		}
		fmt.Fprintf(&buf, "%s = ", k)
		if err := encodeInlineValue(&buf, im.m[k]); err != nil {
			return nil, err
		}
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func encodeInlineValue(buf *bytes.Buffer, v any) error {
	switch val := v.(type) {
	case string:
		fmt.Fprintf(buf, "%q", val)
	case []any:
		buf.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				buf.WriteString(", ")
			}
			if err := encodeInlineValue(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case []string:
		buf.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				buf.WriteString(", ")
			}
			fmt.Fprintf(buf, "%q", elem)
		}
		buf.WriteByte(']')
	case bool:
		fmt.Fprintf(buf, "%t", val)
	case int64:
		fmt.Fprintf(buf, "%d", val)
	case float64:
		fmt.Fprintf(buf, "%v", val)
	default:
		fmt.Fprintf(buf, "%q", fmt.Sprint(val))
	}
	return nil
}

// camelCase to snake_case mapping for launcher fields
var camelToSnake = map[string]string{
	"dockerHost":            "docker_host",
	"networkMode":           "network_mode",
	"engineHost":            "engine_host",
	"engineSecure":          "engine_secure",
	"serviceAccount":        "service_account",
	"apiServer":             "api_server",
	"imagePullPolicy":       "image_pull_policy",
	"imagePullSecrets":      "image_pull_secrets",
	"hostAliases":           "host_aliases",
	"nodeSelector":          "node_selector",
	"caCert":                "ca_cert",
	"activeDeadlineSeconds": "active_deadline_seconds",
	"volumeMounts":          "volume_mounts",
	"taskDefinition":        "task_definition",
	"containerName":         "container_name",
	"launchType":            "launch_type",
	"capacityProvider":      "capacity_provider",
	"securityGroups":        "security_groups",
	"assignPublicIp":        "assign_public_ip",
	"platformVersion":       "platform_version",
	"tokenSecret":           "token_secret",
	"credentialsSecrets":    "credentials_secrets",
	"roleArn":               "role_arn",
	"roleExternalId":        "role_external_id",
	"envSecrets":            "env_secrets",
}

var snakeToCamel map[string]string

func init() {
	snakeToCamel = make(map[string]string, len(camelToSnake))
	for k, v := range camelToSnake {
		snakeToCamel[v] = k
	}
	// Old names, read on import and renamed with the camelCase ones.
	snakeToCamel["server_host"] = "serverHost"
	snakeToCamel["server_secure"] = "serverSecure"
}

// exportedPool is a pool at one of its versions as an export gives a pool:
// with tags and modules left out where it has none.
func exportedPool(pool map[string]any) map[string]any {
	exported := make(map[string]any, len(pool))
	for key, value := range pool {
		switch v := value.(type) {
		case map[string]any:
			if len(v) == 0 && (key == "provides" || key == "accepts") {
				continue
			}
		case []any:
			if len(v) == 0 && key == "modules" {
				continue
			}
		case nil:
			continue
		}
		exported[key] = value
	}
	return exported
}

func apiPoolToTOML(pool map[string]any) map[string]any {
	result := make(map[string]any)

	if modules, ok := pool["modules"]; ok {
		result["modules"] = modules
	}
	if provides, ok := pool["provides"]; ok {
		if m, ok := provides.(map[string]any); ok {
			result["provides"] = inlineMap{m}
		} else {
			result["provides"] = provides
		}
	}
	if accepts, ok := pool["accepts"]; ok {
		if m, ok := accepts.(map[string]any); ok {
			result["accepts"] = inlineMap{m}
		} else {
			result["accepts"] = accepts
		}
	}
	if idleTimeout, ok := pool["idleTimeoutMs"]; ok {
		if ms, ok := tomlNumber(idleTimeout).(int64); ok {
			result["idle_timeout"] = formatDurationMs(ms)
		}
	}
	if policy, ok := pool["launchPolicy"]; ok {
		result["launch_policy"] = policy
	}
	if maxWorkers, ok := pool["maxWorkers"]; ok {
		result["max_workers"] = tomlNumber(maxWorkers)
	}
	if maxExecutions, ok := pool["maxExecutions"]; ok {
		result["max_executions"] = tomlNumber(maxExecutions)
	}
	if maxDuration, ok := pool["maxDurationMs"]; ok {
		if ms, ok := tomlNumber(maxDuration).(int64); ok {
			result["max_duration"] = formatDurationMs(ms)
		}
	}
	if launcher, ok := pool["launcher"].(map[string]any); ok {
		result["launcher"] = apiLauncherToTOML(launcher)
	}
	return result
}

func apiLauncherToTOML(launcher map[string]any) map[string]any {
	launcher = maps.Clone(launcher)
	renameLegacyLauncherFields(launcher)
	result := make(map[string]any)
	for k, v := range launcher {
		key := k
		if snakeKey, ok := camelToSnake[k]; ok {
			key = snakeKey
		}
		if key == "env" || key == "env_secrets" || key == "credentials_secrets" {
			if m, ok := v.(map[string]any); ok {
				result[key] = inlineMap{m}
				continue
			}
		}
		result[key] = tomlNumber(v)
	}
	return result
}

// tomlNumber keeps a whole number whole in TOML. JSON numbers arrive as
// float64, and every numeric pool field is an integer, so without this
// a concurrency of 8 would be exported as 8.0.
func tomlNumber(v any) any {
	if f, ok := v.(float64); ok && f == float64(int64(f)) {
		return int64(f)
	}
	return v
}

func tomlPoolToAPI(pool map[string]any) (map[string]any, error) {
	result := make(map[string]any)

	if modules, ok := pool["modules"]; ok {
		result["modules"] = toStringSlice(modules)
	}
	if provides, ok := pool["provides"]; ok {
		result["provides"] = toStringSliceMap(provides)
	}
	if accepts, ok := pool["accepts"]; ok {
		result["accepts"] = toStringSliceMap(accepts)
	}
	if idleTimeout, ok := pool["idle_timeout"]; ok {
		text, ok := idleTimeout.(string)
		if !ok {
			return nil, fmt.Errorf("idle_timeout must be a duration string (e.g. \"5m\")")
		}
		ms, err := parseDurationMs(text)
		if err != nil {
			return nil, fmt.Errorf("idle_timeout: %w", err)
		}
		result["idleTimeoutMs"] = ms
	}
	if policy, ok := pool["launch_policy"]; ok {
		result["launchPolicy"] = policy
	}
	if maxWorkers, ok := pool["max_workers"]; ok {
		result["maxWorkers"] = maxWorkers
	}
	if maxExecutions, ok := pool["max_executions"]; ok {
		result["maxExecutions"] = maxExecutions
	}
	if maxDuration, ok := pool["max_duration"]; ok {
		text, ok := maxDuration.(string)
		if !ok {
			return nil, fmt.Errorf("max_duration must be a duration string (e.g. \"15m\")")
		}
		ms, err := parseDurationMs(text)
		if err != nil {
			return nil, fmt.Errorf("max_duration: %w", err)
		}
		result["maxDurationMs"] = ms
	}
	if launcher, ok := pool["launcher"].(map[string]any); ok {
		result["launcher"] = tomlLauncherToAPI(launcher)
	}
	return result, nil
}

func tomlLauncherToAPI(launcher map[string]any) map[string]any {
	result := make(map[string]any)
	for k, v := range launcher {
		if camelKey, ok := snakeToCamel[k]; ok {
			result[camelKey] = v
		} else {
			result[k] = v
		}
	}
	renameLegacyLauncherFields(result)
	// Ensure concurrency is an integer (TOML int64 → JSON number)
	if c, ok := result["concurrency"]; ok {
		if i, ok := c.(int64); ok {
			result["concurrency"] = int(i)
		}
	}
	return result
}

// toStringSlice converts a TOML array to []string for the API
func toStringSlice(v any) []string {
	switch val := v.(type) {
	case []any:
		result := make([]string, 0, len(val))
		for _, item := range val {
			if s, ok := item.(string); ok {
				result = append(result, s)
			}
		}
		return result
	case []string:
		return val
	default:
		return nil
	}
}

// toStringSliceMap converts TOML map values to map[string][]string, except
// that `true` (any value) is kept, and a `false` key is dropped
func toStringSliceMap(v any) map[string]any {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	result := make(map[string]any)
	for k, val := range m {
		if b, ok := val.(bool); ok {
			if b {
				result[k] = true
			}
			continue
		}
		result[k] = toStringSlice(val)
	}
	return result
}

// Diff computation

type poolChange struct {
	name   string
	action string // "create", "delete", "update", "replace"
}

func computePoolChanges(current, desired map[string]map[string]any) []poolChange {
	var changes []poolChange

	// Collect all pool names
	names := make(map[string]bool)
	for name := range current {
		names[name] = true
	}
	for name := range desired {
		names[name] = true
	}

	sorted := make([]string, 0, len(names))
	for name := range names {
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)

	for _, name := range sorted {
		cur, inCurrent := current[name]
		des, inDesired := desired[name]

		if !inCurrent && inDesired {
			changes = append(changes, poolChange{name: name, action: "create"})
		} else if inCurrent && !inDesired {
			changes = append(changes, poolChange{name: name, action: "delete"})
		} else if inCurrent && inDesired {
			if poolsEqual(cur, des) {
				continue
			}
			// Check if launcher type changed → replace
			curType := getLauncherType(cur)
			desType := getLauncherType(des)
			if curType != "" && desType != "" && curType != desType {
				changes = append(changes, poolChange{name: name, action: "replace"})
			} else {
				changes = append(changes, poolChange{name: name, action: "update"})
			}
		}
	}

	return changes
}

func getLauncherType(pool map[string]any) string {
	if launcher, ok := pool["launcher"].(map[string]any); ok {
		if t, ok := launcher["type"].(string); ok {
			return t
		}
	}
	return ""
}

func poolsEqual(a, b map[string]any) bool {
	aj, _ := json.Marshal(normalizeForComparison(a))
	bj, _ := json.Marshal(normalizeForComparison(b))
	return string(aj) == string(bj)
}

// normalizeForComparison normalizes a pool config for comparison.
// Removes empty/nil values and sorts maps for consistent JSON output.
func normalizeForComparison(v any) any {
	switch val := v.(type) {
	case map[string]any:
		result := make(map[string]any)
		for k, v := range val {
			nv := normalizeForComparison(v)
			if !isEmptyValue(nv) {
				result[k] = nv
			}
		}
		if len(result) == 0 {
			return nil
		}
		return result
	case []any:
		result := make([]any, len(val))
		for i, item := range val {
			result[i] = normalizeForComparison(item)
		}
		return result
	case []string:
		// Convert to []any for consistent handling
		result := make([]any, len(val))
		for i, s := range val {
			result[i] = s
		}
		return result
	case int64:
		return float64(val)
	case int:
		return float64(val)
	default:
		return v
	}
}

func isEmptyValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map, reflect.Slice:
		return rv.Len() == 0
	case reflect.String:
		return rv.String() == ""
	}
	return false
}

// Diff display

func printPoolChanges(changes []poolChange, current, desired map[string]map[string]any) {
	for _, c := range changes {
		switch c.action {
		case "create":
			fmt.Printf("\n  %s+ %s%s (create)\n", colorGreen, c.name, colorReset)
			printPoolConfig(desired[c.name], "    ", colorGreen)

		case "delete":
			fmt.Printf("\n  %s- %s%s (delete)\n", colorRed, c.name, colorReset)
			printPoolConfig(current[c.name], "    ", colorRed)

		case "replace":
			fmt.Printf("\n  %s~ %s%s (replace — launcher type changed)\n", colorYellow, c.name, colorReset)
			fmt.Printf("    %sBefore:%s\n", colorRed, colorReset)
			printPoolConfig(current[c.name], "      ", colorRed)
			fmt.Printf("    %sAfter:%s\n", colorGreen, colorReset)
			printPoolConfig(desired[c.name], "      ", colorGreen)

		case "update":
			fmt.Printf("\n  %s~ %s%s (update)\n", colorYellow, c.name, colorReset)
			printFieldDiffs(current[c.name], desired[c.name], "    ")
		}
	}
	fmt.Println()
}

func printPoolConfig(pool map[string]any, indent, color string) {
	if modules := getAnySlice(pool, "modules"); len(modules) > 0 {
		fmt.Printf("%s%smodules: %s%s\n", indent, color, formatSlice(modules), colorReset)
	}
	if provides, ok := pool["provides"].(map[string]any); ok && len(provides) > 0 {
		fmt.Printf("%s%sprovides: %s%s\n", indent, color, formatTagSet(provides), colorReset)
	}
	if accepts, ok := pool["accepts"].(map[string]any); ok && len(accepts) > 0 {
		fmt.Printf("%s%saccepts: %s%s\n", indent, color, formatTagSet(accepts), colorReset)
	}
	for _, field := range poolSettings {
		if value, ok := pool[field.key]; ok && value != nil {
			fmt.Printf("%s%s%s: %s%s\n", indent, color, field.name, field.format(value), colorReset)
		}
	}
	if launcher, ok := pool["launcher"].(map[string]any); ok {
		for _, key := range sortedKeys(launcher) {
			fmt.Printf("%s%slauncher.%s: %s%s\n", indent, color, key, formatValue(launcher[key]), colorReset)
		}
	}
}

func printFieldDiffs(before, after map[string]any, indent string) {
	// Collect all top-level field paths and compare
	type fieldDiff struct {
		path      string
		before    any
		after     any
		isChanged bool
	}

	var diffs []fieldDiff

	// Compare simple fields
	for _, field := range []string{"modules", "provides", "accepts"} {
		bv := before[field]
		av := after[field]
		bj, _ := json.Marshal(normalizeForComparison(bv))
		aj, _ := json.Marshal(normalizeForComparison(av))
		if string(bj) != string(aj) {
			diffs = append(diffs, fieldDiff{path: field, before: bv, after: av, isChanged: true})
		}
	}

	// The pool's own settings, named as they're written on --set
	for _, field := range poolSettings {
		bv, av := before[field.key], after[field.key]
		if valuesEqual(bv, av) {
			continue
		}
		var bf, af any
		if bv != nil {
			bf = field.format(bv)
		}
		if av != nil {
			af = field.format(av)
		}
		diffs = append(diffs, fieldDiff{path: field.name, before: bf, after: af, isChanged: true})
	}

	// Compare launcher fields individually
	bLauncher, _ := before["launcher"].(map[string]any)
	aLauncher, _ := after["launcher"].(map[string]any)
	if bLauncher != nil || aLauncher != nil {
		if bLauncher == nil {
			bLauncher = make(map[string]any)
		}
		if aLauncher == nil {
			aLauncher = make(map[string]any)
		}

		// For env, node_selector — diff per key
		allLauncherKeys := make(map[string]bool)
		for k := range bLauncher {
			allLauncherKeys[k] = true
		}
		for k := range aLauncher {
			allLauncherKeys[k] = true
		}

		sortedLKeys := make([]string, 0, len(allLauncherKeys))
		for k := range allLauncherKeys {
			sortedLKeys = append(sortedLKeys, k)
		}
		sort.Strings(sortedLKeys)

		for _, k := range sortedLKeys {
			bv := bLauncher[k]
			av := aLauncher[k]

			// For map fields (env, nodeSelector, etc.), diff per key
			bMap, bIsMap := bv.(map[string]any)
			aMap, aIsMap := av.(map[string]any)
			if bIsMap || aIsMap {
				if bMap == nil {
					bMap = make(map[string]any)
				}
				if aMap == nil {
					aMap = make(map[string]any)
				}
				allSubKeys := make(map[string]bool)
				for sk := range bMap {
					allSubKeys[sk] = true
				}
				for sk := range aMap {
					allSubKeys[sk] = true
				}
				sortedSubKeys := make([]string, 0, len(allSubKeys))
				for sk := range allSubKeys {
					sortedSubKeys = append(sortedSubKeys, sk)
				}
				sort.Strings(sortedSubKeys)

				for _, sk := range sortedSubKeys {
					sbv := bMap[sk]
					sav := aMap[sk]
					if !valuesEqual(sbv, sav) {
						diffs = append(diffs, fieldDiff{
							path:      "launcher." + k + "." + sk,
							before:    sbv,
							after:     sav,
							isChanged: true,
						})
					}
				}
			} else if !valuesEqual(bv, av) {
				diffs = append(diffs, fieldDiff{
					path:      "launcher." + k,
					before:    bv,
					after:     av,
					isChanged: true,
				})
			}
		}
	}

	for _, d := range diffs {
		if d.before == nil {
			fmt.Printf("%s%s+ %s: %s%s\n", indent, colorGreen, d.path, formatValue(d.after), colorReset)
		} else if d.after == nil {
			fmt.Printf("%s%s- %s: %s%s\n", indent, colorRed, d.path, formatValue(d.before), colorReset)
		} else {
			fmt.Printf("%s%s~ %s: %s -> %s%s\n", indent, colorYellow, d.path, formatValue(d.before), formatValue(d.after), colorReset)
		}
	}
}

// poolSettings are a pool's settings besides its modules, tags and
// launcher, by their API field, as they're shown in a plan: under the names
// they're written with on --set, durations as durations.
var poolSettings = []struct {
	key    string
	name   string
	format func(any) string
}{
	{"idleTimeoutMs", "idleTimeout", formatDurationValue},
	{"launchPolicy", "launchPolicy", formatValue},
	{"maxWorkers", "maxWorkers", formatValue},
	{"maxExecutions", "maxExecutions", formatValue},
	{"maxDurationMs", "maxDuration", formatDurationValue},
}

// formatDurationValue shows a count of milliseconds, as JSON or TOML gives
// it, as a duration.
func formatDurationValue(v any) string {
	if ms, ok := tomlNumber(normalizeForComparison(v)).(int64); ok {
		return formatDurationMs(ms)
	}
	return formatValue(v)
}

func valuesEqual(a, b any) bool {
	aj, _ := json.Marshal(normalizeForComparison(a))
	bj, _ := json.Marshal(normalizeForComparison(b))
	return string(aj) == string(bj)
}

func formatValue(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case bool:
		return fmt.Sprintf("%v", val)
	case float64:
		if val == float64(int(val)) {
			return fmt.Sprintf("%d", int(val))
		}
		return fmt.Sprintf("%g", val)
	case int64:
		return fmt.Sprintf("%d", val)
	case int:
		return fmt.Sprintf("%d", val)
	case []any:
		return formatSlice(val)
	case []string:
		items := make([]any, len(val))
		for i, s := range val {
			items[i] = s
		}
		return formatSlice(items)
	case map[string]any:
		return formatMap(val)
	case nil:
		return "(none)"
	default:
		return fmt.Sprintf("%v", v)
	}
}

func formatSlice(items []any) string {
	parts := make([]string, 0, len(items))
	for _, item := range items {
		parts = append(parts, fmt.Sprintf("%v", item))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func formatMap(m map[string]any) string {
	keys := sortedKeys(m)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%v", k, m[k]))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func formatTagSet(set map[string]any) string {
	return tags.FromJSON(set).Format()
}

func getAnySlice(m map[string]any, key string) []any {
	switch v := m[key].(type) {
	case []any:
		return v
	case []string:
		// (As a pool read from a file has its modules)
		return toAnySlice(v)
	}
	return nil
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
