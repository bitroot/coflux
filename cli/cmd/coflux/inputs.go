package main

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/spf13/cobra"
)

var inputsCmd = &cobra.Command{
	Use:   "inputs",
	Short: "Manage inputs",
}

func init() {
	inputsCmd.AddCommand(inputsListCmd)
	inputsCmd.AddCommand(inputsInspectCmd)
	inputsCmd.AddCommand(inputsRespondCmd)
	inputsCmd.AddCommand(inputsDismissCmd)
}

// inputs list

var (
	inputsListRun string
	inputsListAll bool
)

var inputsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List pending inputs",
	Args:  noArgs,
	Long: `List inputs with active dependencies (executions waiting for a response).

With --all, the workspace's most recent other inputs are listed too: those that
have been responded to, dismissed or cancelled, and those that are inactive
(unanswered, with nothing waiting on them).`,
	RunE: runInputsList,
}

func init() {
	inputsListCmd.Flags().StringVar(&inputsListRun, "run", "", "Filter by run ID")
	inputsListCmd.Flags().BoolVar(&inputsListAll, "all", false, "Include recent inputs that aren't pending")
}

// inputState names how an input in a workspace's list stands: by its
// response, or else by whether anything is waiting on it.
func inputState(entry map[string]any) string {
	if response, ok := entry["response"].(map[string]any); ok {
		switch getString(response, "type") {
		case "value":
			return "responded"
		case "dismissed":
			return "dismissed"
		case "cancelled":
			return "cancelled"
		}
	}
	if active, _ := entry["active"].(bool); active {
		return "pending"
	}
	return "inactive"
}

func runInputsList(cmd *cobra.Command, args []string) error {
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

	data, err := client.CaptureTopic(cmd.Context(), "workspaces/"+wsID+"/inputs")
	if err != nil {
		return err
	}

	// The topic lists recent inputs besides the pending ones, which are left
	// out unless asked for. Filter by run too, if requested.
	filtered := make(map[string]any)
	for id, v := range data {
		entry, ok := v.(map[string]any)
		if !ok {
			continue
		}
		if !inputsListAll && inputState(entry) != "pending" {
			continue
		}
		if inputsListRun != "" && getString(entry, "runId") != inputsListRun {
			continue
		}
		filtered[id] = v
	}
	data = filtered

	if isOutput("json") {
		return outputJSON(data)
	}

	if len(data) == 0 {
		if inputsListAll {
			fmt.Println("No inputs.")
		} else {
			fmt.Println("No pending inputs.")
		}
		return nil
	}

	// Newest first.
	ids := make([]string, 0, len(data))
	for id := range data {
		ids = append(ids, id)
	}
	createdAt := func(id string) int64 {
		return getInt64(data[id].(map[string]any), "createdAt")
	}
	sort.Slice(ids, func(i, j int) bool {
		if createdAt(ids[i]) != createdAt(ids[j]) {
			return createdAt(ids[i]) > createdAt(ids[j])
		}
		return ids[i] < ids[j]
	})

	var rows [][]string
	for _, id := range ids {
		entry := data[id].(map[string]any)
		title := getString(entry, "title")
		if title == "" {
			title = "-"
		}
		requires := ""
		if r, ok := entry["requires"].(map[string]any); ok {
			requires = formatTagSet(r)
		}

		row := []string{
			id,
			title,
			getString(entry, "runId"),
			requires,
			formatMillis(createdAt(id)),
		}
		if inputsListAll {
			row = append(row, inputState(entry))
		}
		rows = append(rows, row)
	}

	headers := []string{"ID", "Title", "Run", "Requires", "Created"}
	if inputsListAll {
		headers = append(headers, "State")
	}
	printTable(headers, rows)
	return nil
}

// inputs inspect

var inputsInspectCmd = &cobra.Command{
	Use:   "inspect <input-id>",
	Short: "Inspect an input",
	Args:  cobra.ExactArgs(1),
	RunE:  runInputsInspect,
}

func runInputsInspect(cmd *cobra.Command, args []string) error {
	inputID := args[0]

	client, err := newClient()
	if err != nil {
		return err
	}

	input, err := client.GetInput(cmd.Context(), inputID)
	if err != nil {
		return err
	}

	if isOutput("json") {
		return outputJSON(input)
	}

	fmt.Printf("Input: %s\n", inputID)

	if key := getString(input, "key"); key != "" {
		fmt.Printf("Key: %s\n", key)
	}

	fmt.Printf("Created: %s\n", formatMillis(getInt64(input, "createdAt")))

	if r, ok := input["requires"].(map[string]any); ok && len(r) > 0 {
		fmt.Printf("Requires: %s\n", formatTagSet(r))
	}

	// Display prompt
	template := getString(input, "template")
	if template != "" {
		fmt.Printf("\nPrompt: %s\n", template)
	}

	// Display schema
	if schema, ok := input["schema"].(string); ok && schema != "" {
		// Pretty-print the JSON schema
		var parsed any
		if json.Unmarshal([]byte(schema), &parsed) == nil {
			pretty, err := json.MarshalIndent(parsed, "  ", "  ")
			if err == nil {
				fmt.Printf("Schema:\n  %s\n", string(pretty))
			} else {
				fmt.Printf("Schema: %s\n", schema)
			}
		} else {
			fmt.Printf("Schema: %s\n", schema)
		}
	}

	// Display response status
	if resp, ok := input["response"].(map[string]any); ok && resp != nil {
		respType := getString(resp, "type")
		respondedAt := getInt64(resp, "createdAt")
		fmt.Printf("\nStatus: %s\n", respType)
		fmt.Printf("Responded: %s\n", formatMillis(respondedAt))

		if respType == "value" {
			if value, ok := resp["value"]; ok {
				valueJSON, err := json.MarshalIndent(value, "  ", "  ")
				if err == nil {
					fmt.Printf("Value:\n  %s\n", string(valueJSON))
				}
			}
		}
	} else {
		fmt.Printf("\nStatus: pending\n")
	}

	return nil
}

// inputs respond

var inputsRespondCmd = &cobra.Command{
	Use:   "respond <input-id> <json-value>",
	Short: "Respond to an input",
	Long:  `Submit a JSON value as the response to an input request.`,
	Args:  cobra.ExactArgs(2),
	RunE:  runInputsRespond,
}

func runInputsRespond(cmd *cobra.Command, args []string) error {
	inputID := args[0]
	valueStr := args[1]

	var value any
	if err := json.Unmarshal([]byte(valueStr), &value); err != nil {
		return fmt.Errorf("invalid JSON value: %w", err)
	}

	client, err := newClient()
	if err != nil {
		return err
	}

	if err := client.RespondInput(cmd.Context(), inputID, value); err != nil {
		return err
	}

	if isOutput("json") {
		return outputJSON(map[string]any{"responded": true})
	}

	fmt.Printf("Input '%s' responded.\n", inputID)
	return nil
}

// inputs dismiss

var inputsDismissCmd = &cobra.Command{
	Use:   "dismiss <input-id>",
	Short: "Dismiss an input",
	Args:  cobra.ExactArgs(1),
	RunE:  runInputsDismiss,
}

func runInputsDismiss(cmd *cobra.Command, args []string) error {
	inputID := args[0]

	client, err := newClient()
	if err != nil {
		return err
	}

	if err := client.DismissInput(cmd.Context(), inputID); err != nil {
		return err
	}

	if isOutput("json") {
		return outputJSON(map[string]any{"dismissed": true})
	}

	fmt.Printf("Input '%s' dismissed.\n", inputID)
	return nil
}
