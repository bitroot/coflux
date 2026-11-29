package main

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/spf13/cobra"
)

var (
	runsListModule string
	runsListStatus string
)

// How a run in the list stands, which is what --status takes.
var runStatuses = []string{"running", "queued", "completed", "errored", "aborted", "cancelled"}

var runsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List recent runs",
	Long: `List the runs most recently started in the workspace, across its workflows,
newest first. The engine lists the latest 100, which is what --module and
--status filter.

A run's status is 'running' or 'queued' while anything of it is unfinished.
After that it's how its first step ended: 'completed', 'errored', 'aborted'
or 'cancelled'.

Example:
  coflux runs list
  coflux runs list --status errored
  coflux runs list --module myapp.workflows -o json`,
	Args: cobra.NoArgs,
	RunE: runRunsList,
}

func init() {
	runsListCmd.Flags().StringVar(&runsListModule, "module", "", "Only runs of this module's workflows")
	runsListCmd.Flags().StringVar(&runsListStatus, "status", "", "Only runs with this status ("+strings.Join(runStatuses, ", ")+")")
	runsCmd.AddCommand(runsListCmd)
}

type runEntry struct {
	id        string
	module    string
	target    string
	status    string
	createdAt int64
	createdBy string // who started it, as "<type> <id>", if anyone in particular
	raw       map[string]any
}

// runStatus is what's unfinished of a run, while anything is, and otherwise
// how its first step ended.
func runStatus(run map[string]any) string {
	if active := getString(run, "active"); active != "" {
		return active
	}
	return getString(run, "outcome")
}

// listRuns turns the runs topic's value into its runs, newest first, leaving
// out those that the filters (where given) don't match.
func listRuns(data map[string]any, module, status string) []runEntry {
	var entries []runEntry
	for id, v := range data {
		run, ok := v.(map[string]any)
		if !ok {
			continue
		}
		entry := runEntry{
			id:        id,
			module:    getString(run, "module"),
			target:    getString(run, "target"),
			status:    runStatus(run),
			createdAt: getInt64(run, "createdAt"),
			raw:       run,
		}
		if principal, ok := run["createdBy"].(map[string]any); ok {
			entry.createdBy = fmt.Sprintf("%s %s", getString(principal, "type"), getString(principal, "externalId"))
		}
		if module != "" && entry.module != module {
			continue
		}
		if status != "" && entry.status != status {
			continue
		}
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].createdAt != entries[j].createdAt {
			return entries[i].createdAt > entries[j].createdAt
		}
		return entries[i].id < entries[j].id
	})
	return entries
}

func runRunsList(cmd *cobra.Command, args []string) error {
	if runsListStatus != "" && !slices.Contains(runStatuses, runsListStatus) {
		return fmt.Errorf("invalid status %q (expected one of: %s)", runsListStatus, strings.Join(runStatuses, ", "))
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	wsName, err := requireWorkspace()
	if err != nil {
		return err
	}

	wsID, err := resolveWorkspaceID(cmd.Context(), client, wsName)
	if err != nil {
		return err
	}

	data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+wsID+"/runs")
	if err != nil {
		return err
	}

	entries := listRuns(data, runsListModule, runsListStatus)

	if isOutput("json") {
		runs := make([]map[string]any, 0, len(entries))
		for _, e := range entries {
			runs = append(runs, e.raw)
		}
		return outputJSON(runs)
	}

	if len(entries) == 0 {
		if runsListModule != "" || runsListStatus != "" {
			fmt.Println("No matching runs.")
		} else {
			fmt.Println("No runs.")
		}
		return nil
	}

	var rows [][]string
	for _, e := range entries {
		status := e.status
		if status == "" {
			status = "-"
		}
		by := e.createdBy
		if by == "" {
			by = "-"
		}
		rows = append(rows, []string{
			e.id,
			e.module + "/" + e.target,
			status,
			formatMillis(e.createdAt),
			by,
		})
	}

	printTable([]string{"ID", "Workflow", "Status", "Started", "Started by"}, rows)
	return nil
}
