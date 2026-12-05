package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bitroot/coflux/cli/internal/tags"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

var queueNoWatch bool

var queueCmd = &cobra.Command{
	Use:   "queue",
	Short: "Show the execution queue",
	Args:  noArgs,
	Long: `Show the execution queue.

In a terminal, the queue is watched as it changes. Otherwise (piped, or in a
script) it's shown once.`,
	RunE: runQueue,
}

func init() {
	queueCmd.Flags().BoolVar(&queueNoWatch, "no-watch", false, "Show queue snapshot and exit, even in a terminal")
}

type queueEntry struct {
	id           string
	module       string
	target       string
	executeAfter float64
	assignedAt   float64
	dependencies []string
	requires     tags.Set
	// Why no worker has taken it, where that's all it's waiting for (the
	// reason of its "workers" gate).
	workers string
}

func parseQueueEntries(data map[string]any) []queueEntry {
	var entries []queueEntry
	for id, raw := range data {
		e, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		entry := queueEntry{id: id}
		entry.module, _ = e["module"].(string)
		entry.target, _ = e["target"].(string)
		if ea, ok := e["executeAfter"].(float64); ok {
			entry.executeAfter = ea
		}
		if aa, ok := e["assignedAt"].(float64); ok {
			entry.assignedAt = aa
		}
		if deps, ok := e["dependencies"].([]any); ok {
			for _, d := range deps {
				if label, ok := parseQueueDependency(d); ok {
					entry.dependencies = append(entry.dependencies, label)
				}
				if gate, ok := d.(map[string]any); ok && gate["type"] == "workers" {
					entry.workers, _ = gate["reason"].(string)
				}
			}
		}
		entry.requires = tags.FromJSON(e["requires"])
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		return compareIDs(entries[i].id, entries[j].id) < 0
	})
	return entries
}

// parseQueueDependency renders one gate holding an execution back. Not every
// gate names an execution — a suspend can wait on a catalog path, an input or
// a stream — and an unrecognised kind still has to count, otherwise the status
// falls through to "unknown" for an execution that is plainly waiting.
func parseQueueDependency(raw any) (string, bool) {
	// Pre-0.12 engines send bare execution IDs.
	if s, ok := raw.(string); ok {
		return s, true
	}
	d, ok := raw.(map[string]any)
	if !ok {
		return "", false
	}
	kind, _ := d["type"].(string)
	switch kind {
	case "execution":
		if id, ok := d["executionId"].(string); ok {
			return id, true
		}
	case "input":
		if id, ok := d["inputId"].(string); ok {
			return "input " + id, true
		}
	case "stream":
		sequence, _ := d["sequence"].(float64)
		if stepID, ok := d["stepId"].(string); ok {
			index, _ := d["index"].(float64)
			return fmt.Sprintf("stream %s:%d@%d", stepID, int(index), int(sequence)), true
		}
		return fmt.Sprintf("stream @%d", int(sequence)), true
	case "catalog":
		// Trailing '+' for "whatever comes after this version", matching how
		// the run topic keys a catalog wait.
		path, _ := d["path"].(string)
		number, _ := d["number"].(float64)
		return fmt.Sprintf("catalog %s@%d+", path, int(number)), true
	case "concurrency":
		// Naming the holders is the point: a gate with nothing to point at
		// can't be told apart from a stuck scheduler.
		limit, _ := d["limit"].(float64)
		var holders []string
		if raw, ok := d["holders"].([]any); ok {
			for _, h := range raw {
				if id, ok := h.(string); ok {
					holders = append(holders, id)
				}
			}
		}
		if len(holders) > 0 {
			return fmt.Sprintf("concurrency limit %d (held by %s)", int(limit), strings.Join(holders, ", ")), true
		}
		return fmt.Sprintf("concurrency limit %d", int(limit)), true
	case "workers":
		return describeWorkersGate(d), true
	case "hold":
		// The whole project's, rather than anything about this execution.
		if reason, ok := d["reason"].(string); ok {
			return fmt.Sprintf("project on hold (%s)", reason), true
		}
		return "project on hold", true
	}
	return kind, kind != ""
}

// describeWorkersGate says why no worker has taken an execution that's ready,
// as the engine reasons it: the pools that would take it, and what's keeping
// them from it.
func describeWorkersGate(d map[string]any) string {
	var names []string
	if raw, ok := d["pools"].([]any); ok {
		for _, name := range raw {
			if s, ok := name.(string); ok {
				names = append(names, s)
			}
		}
	}
	pools := "pool " + strings.Join(names, ", ")
	if len(names) > 1 {
		pools = "pools " + strings.Join(names, ", ")
	}
	// When it's next tried, where the engine is holding off.
	in := ""
	if retryAt, ok := d["retryAt"].(float64); ok {
		if wait := int64(retryAt) - time.Now().UnixMilli(); wait > 0 {
			in = " in " + formatDurationMs((wait+999)/1000*1000)
		}
	}
	reason, _ := d["reason"].(string)
	switch reason {
	case "starting":
		if in != "" {
			return fmt.Sprintf("a worker, launching%s (%s)", in, pools)
		}
		return fmt.Sprintf("a worker starting (%s)", pools)
	case "failing":
		text := pools + " failing"
		if failure, ok := d["error"].(string); ok && failure != "" {
			text += ": " + failure
		}
		if in != "" {
			text += ", retrying" + in
		}
		return text
	case "undeclared":
		text := "workers of " + pools + " don't run it"
		if in != "" {
			text += ", retrying" + in
		}
		return text
	case "full":
		return pools + " at its worker limit"
	case "busy":
		return "a worker with room"
	case "disabled":
		return pools + " disabled"
	case "too_long":
		return "timeout longer than " + pools + " takes"
	case "requires":
		return "no pool provides what it requires"
	case "none":
		return "no pool or worker hosts it"
	}
	return "a worker (" + reason + ")"
}

// stuckWithoutWorkers is the reasons that won't pass by themselves: someone
// has to change something.
var stuckWithoutWorkers = map[string]bool{
	"failing": true, "undeclared": true, "disabled": true, "too_long": true, "requires": true, "none": true,
}

type queueStatus string

const (
	queueStatusScheduled    queueStatus = "scheduled"
	queueStatusPaused       queueStatus = "paused"
	queueStatusDependencies queueStatus = "dependencies"
	queueStatusNoSession    queueStatus = "no-session"
	queueStatusNoWorker     queueStatus = "no-worker"
	queueStatusUnknown      queueStatus = "unknown"
	queueStatusAssigned     queueStatus = "assigned"
)

func getQueueEntryStatus(e queueEntry, sessions []sessionEntry, workspaceState string) queueStatus {
	if e.assignedAt > 0 {
		return queueStatusAssigned
	}
	if e.executeAfter > 0 && e.executeAfter > float64(time.Now().UnixMilli()) {
		return queueStatusScheduled
	}
	// Ahead of the workspace pause: resuming the workspace wouldn't release an
	// execution that's still waiting on something, so the gate is the more
	// useful answer to "why isn't this running?".
	if len(e.dependencies) > 0 {
		if stuckWithoutWorkers[e.workers] {
			return queueStatusNoWorker
		}
		return queueStatusDependencies
	}
	if workspaceState == "paused" {
		return queueStatusPaused
	}
	if !hasCompatibleSessionForEntry(e, sessions) {
		return queueStatusNoSession
	}
	return queueStatusUnknown
}

func hasCompatibleSessionForEntry(e queueEntry, sessions []sessionEntry) bool {
	for _, s := range sessions {
		if !s.connected {
			continue
		}
		if s.workerState != "" && s.workerState != "active" {
			continue
		}
		if s.concurrency > 0 && s.executions >= s.concurrency {
			continue
		}
		if !sessionHasTarget(s, e.module, e.target) {
			continue
		}
		if !sessionSatisfiesRequires(s, e.requires) {
			continue
		}
		return true
	}
	return false
}

func sessionHasTarget(s sessionEntry, module, target string) bool {
	if s.targetMap == nil {
		return false
	}
	targets, ok := s.targetMap[module]
	if !ok {
		return false
	}
	for _, t := range targets {
		if t == target {
			return true
		}
	}
	return false
}

func sessionSatisfiesRequires(s sessionEntry, requires tags.Set) bool {
	return tags.CanMeet(s.provides, s.accepts, requires)
}

func queueStatusIndicator(status queueStatus) string {
	switch status {
	case queueStatusAssigned:
		return colorBlue + "●" + colorReset
	case queueStatusScheduled:
		return colorDim + "●" + colorReset
	case queueStatusPaused:
		return colorYellow + "●" + colorReset
	case queueStatusDependencies:
		return "\033[38;5;208m●" + colorReset // orange
	case queueStatusNoSession, queueStatusNoWorker:
		return colorRed + "●" + colorReset
	case queueStatusUnknown:
		return "\033[38;5;217m●" + colorReset // light red
	default:
		return colorDim + "●" + colorReset
	}
}

func queueStatusLabel(status queueStatus) string {
	switch status {
	case queueStatusAssigned:
		return "assigned"
	case queueStatusScheduled:
		return "scheduled"
	case queueStatusPaused:
		return "paused"
	case queueStatusDependencies:
		return "waiting"
	case queueStatusNoWorker:
		return "no worker"
	case queueStatusNoSession:
		return "no session"
	case queueStatusUnknown:
		return "unknown"
	default:
		return ""
	}
}

func runQueue(cmd *cobra.Command, args []string) error {
	workspace, err := requireWorkspace()
	if err != nil {
		return err
	}

	token, err := resolveToken()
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

	if isOutput("json") {
		data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+workspaceID+"/queue")
		if err != nil {
			return err
		}
		return outputJSON(data)
	}

	// Watching redraws in place, which only makes sense on a terminal, and
	// never ends, which a script waiting on it can't do anything about.
	if queueNoWatch || !term.IsTerminal(int(os.Stdout.Fd())) {
		data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+workspaceID+"/queue")
		if err != nil {
			return err
		}
		sessionsData, err := client.CaptureTopic(cmd.Context(), "workspaces/"+workspaceID+"/sessions")
		if err != nil {
			return err
		}
		entries := parseQueueEntries(data)
		sessions := parseSessionEntriesWithTargets(sessionsData)
		printQueueTable(entries, sessions, "")
		return nil
	}

	return watchQueue(cmd.Context(), getHost(), isSecure(), token, workspaceID)
}

func printQueueTable(entries []queueEntry, sessions []sessionEntry, workspaceState string) {
	if len(entries) == 0 {
		fmt.Println("Queue is empty.")
		return
	}

	lines := renderQueueTable(entries, sessions, workspaceState)
	for _, line := range lines {
		fmt.Println(line)
	}
}

func watchQueue(ctx context.Context, host string, secure bool, token string, workspaceID string) error {
	return watchTopics(ctx, host, secure, token,
		[]string{
			"workspaces/" + workspaceID + "/queue",
			"workspaces/" + workspaceID + "/sessions",
			"workspaces",
		},
		func(data []map[string]any) []string {
			queueData, sessionsData, workspacesData := data[0], data[1], data[2]
			if queueData == nil || sessionsData == nil {
				return nil
			}

			entries := parseQueueEntries(queueData)
			sessions := parseSessionEntriesWithTargets(sessionsData)

			workspaceState := ""
			if wsMap, ok := workspacesData[workspaceID].(map[string]any); ok {
				workspaceState, _ = wsMap["state"].(string)
			}

			return renderQueueTable(entries, sessions, workspaceState)
		},
	)
}

// parseSessionEntriesWithTargets parses session data including raw target maps
// for compatibility checking.
func parseSessionEntriesWithTargets(data map[string]any) []sessionEntry {
	entries := parseSessionEntries(data)
	// Re-parse to populate targetMap for compatibility checking
	for i, entry := range entries {
		if raw, ok := data[entry.id]; ok {
			if s, ok := raw.(map[string]any); ok {
				if targets, ok := s["targets"].(map[string]any); ok {
					entries[i].targetMap = make(map[string][]string)
					for module, names := range targets {
						if arr, ok := names.([]any); ok {
							for _, n := range arr {
								if name, ok := n.(string); ok {
									entries[i].targetMap[module] = append(entries[i].targetMap[module], name)
								}
							}
						}
					}
				}
			}
		}
	}
	return entries
}

func renderQueueTable(entries []queueEntry, sessions []sessionEntry, workspaceState string) []string {
	headers := []string{"Execution", "Target", "Requires", "Waiting on", "Status"}
	var rows [][]string
	for _, e := range entries {
		status := getQueueEntryStatus(e, sessions, workspaceState)
		target := e.target + " " + colorDim + "(" + e.module + ")" + colorReset
		deps := ""
		if len(e.dependencies) > 0 {
			deps = strings.Join(e.dependencies, ", ")
		}
		rows = append(rows, []string{
			queueStatusIndicator(status) + " " + e.id,
			target,
			formatProvides(e.requires),
			deps,
			colorDim + queueStatusLabel(status) + colorReset,
		})
	}
	return formatTable(headers, rows)
}
