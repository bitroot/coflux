package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bitroot/coflux/cli/internal/enginetest"
)

func poolsEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools", fixture(t, "pools"))
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/gpu", fixture(t, "pool"))
	return engine
}

func TestPoolsListShowsEachPool(t *testing.T) {
	engine := capturedEngine(t)
	pools := fixture(t, "pools")
	pools["cpu"] = map[string]any{
		"launcher": map[string]any{"type": "process"},
		"provides": map[string]any{"zone": []any{"b"}, "arch": []any{"arm", "x86"}},
		"state":    "disabled",
	}
	soon := float64(time.Now().Add(40 * time.Second).UnixMilli())
	pools["bad"] = map[string]any{
		"launcher": map[string]any{"type": "process"},
		"state":    "active",
		"version":  3.0,
		"failing":  map[string]any{"failures": 4.0, "error": "exit_code:1", "retryAt": soon},
	}
	engine.Topic("workspaces/"+capturedWorkspace+"/pools", pools)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/bad", map[string]any{"pool": pools["bad"], "workers": map[string]any{}})

	got := lines(mustRunCLI(t, engine, "pools", "list"))
	// By name, with whether each is disabled or failing, and its tags in order.
	want := []string{
		"Name  State     Launcher  Modules  Provides             Accepts",
		"bad   failing   process   (all)",
		"cpu   disabled  process   (all)    arch:arm,x86 zone:b",
		"gpu   active    docker    test     gpu:A100",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestPoolsGetSaysHowAPoolIsFailing(t *testing.T) {
	engine := capturedEngine(t)
	soon := float64(time.Now().Add(40 * time.Second).UnixMilli())
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/bad", map[string]any{
		"pool": map[string]any{
			"launcher": map[string]any{"type": "process", "directory": "/srv"},
			"state":    "active",
			"version":  3.0,
			"failing":  map[string]any{"failures": 4.0, "error": "exit_code:1", "retryAt": soon},
		},
		"workers": map[string]any{},
	})
	got := mustRunCLI(t, engine, "pools", "get", "bad")
	want := "State: active\n" +
		"Version: 3\n" +
		"Failing: 4 launches in a row (exit_code:1), next tried in 40s\n" +
		"Modules: (all)\n" +
		"Launcher: process\n" +
		"Directory: /srv\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}
}

func TestPoolsListAsJSONIsTheTopic(t *testing.T) {
	engine := poolsEngine(t)
	var got map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "pools", "list", "-o", "json")), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, fixture(t, "pools")) {
		t.Errorf("output = %v", got)
	}

	engine = capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools", map[string]any{})
	if got := mustRunCLI(t, engine, "pools", "list"); got != "No pools found.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestPoolsGetShowsThePoolsConfiguration(t *testing.T) {
	engine := poolsEngine(t)
	got := mustRunCLI(t, engine, "pools", "get", "gpu")
	want := "State: active\n" +
		"Modules: test\n" +
		"Provides: gpu:A100\n" +
		"Idle timeout: 5m\n" +
		"Launcher: docker\n" +
		"Image: app:1\n" +
		"Concurrency: 4\n" +
		"Environment:\n" +
		"  A=1\n" +
		"  B=2\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	var pool map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "pools", "get", "gpu", "-o", "json")), &pool); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(pool, fixture(t, "pool")["pool"]) {
		t.Errorf("output = %v", pool)
	}
}

func TestPoolsGetShowsTheIdentityARoleIsAssumedWith(t *testing.T) {
	pool := func(launcher map[string]any) map[string]any {
		return map[string]any{"pool": map[string]any{"launcher": launcher}}
	}
	identity := "Identity:\n" +
		"  Issuer: https://abc234.cflx.io\n" +
		"  Audience: sts.amazonaws.com\n" +
		"  Subject: workspace:default:pool:"
	tests := []struct {
		name     string
		launcher map[string]any
		issuer   any
		want     bool
	}{
		{"with a role", map[string]any{"type": "ecs", "roleArn": "arn:r"}, "https://abc234.cflx.io", true},
		{"before there's a role", map[string]any{"type": "lambda", "function": "fn"}, "https://abc234.cflx.io", true},
		{"with credentials of its own", map[string]any{"type": "ecs", "roleArn": "arn:r", "credentialsSecrets": map[string]any{"accessKeyId": "a", "secretAccessKey": "b"}}, "https://abc234.cflx.io", false},
		{"on an engine with no identity", map[string]any{"type": "ecs", "roleArn": "arn:r"}, nil, false},
		{"of another type", map[string]any{"type": "docker", "image": "i"}, "https://abc234.cflx.io", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Topic("workspaces/"+capturedWorkspace+"/pools/p", pool(tt.launcher))
			engine.Reply("GET", "/api/discover", map[string]any{"identityIssuer": tt.issuer})
			got := mustRunCLI(t, engine, "pools", "get", "p")
			if strings.Contains(got, identity+"p\n") != tt.want {
				t.Errorf("output:\n%s", got)
			}
		})
	}

	// An engine that can't be asked leaves it out, and the pool is still shown.
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/p", pool(map[string]any{"type": "ecs", "roleArn": "arn:r"}))
	engine.Fail("GET", "/api/discover", http.StatusInternalServerError, map[string]any{"error": "broken"})
	if got := mustRunCLI(t, engine, "pools", "get", "p"); got != "Modules: (all)\nLauncher: ecs\nRole ARN: arn:r\n" {
		t.Errorf("output:\n%s", got)
	}
}

func TestPoolsGetShowsEveryLauncherSetting(t *testing.T) {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/many", map[string]any{"pool": map[string]any{
		"accepts":       map[string]any{"team": []any{"ml"}},
		"launchPolicy":  "demand",
		"maxWorkers":    20.0,
		"maxExecutions": 100.0,
		"maxDurationMs": 900000.0,
		"launcher": map[string]any{
			"type": "ecs", "directory": "/app", "dockerHost": "tcp://d", "namespace": "ns",
			"apiServer": "https://k", "insecure": true, "serviceAccount": "sa", "imagePullPolicy": "Always",
			"tokenSecret": "tok", "function": "fn", "qualifier": "live", "cluster": "c",
			"taskDefinition": "td", "region": "eu-west-2", "containerName": "worker",
			"launchType": "FARGATE", "subnets": []any{"s1", "s2"}, "securityGroups": []any{"g1"},
			"assignPublicIp": true, "platformVersion": "1.4", "credentialsSecrets": map[string]any{"accessKeyId": "aws-id", "secretAccessKey": "aws-key"},
			"roleArn": "arn:r", "roleExternalId": "x", "endpoint": "http://e",
			"serverHost": "old.example.com", "engineSecure": true,
			"adapter": []any{"python", "-m", "coflux"}, "envSecrets": map[string]any{"KEY": "api-key"},
		},
	}})
	got := mustRunCLI(t, engine, "pools", "get", "many")
	want := "Modules: (all)\n" +
		"Accepts: team:ml\n" +
		"Launch policy: demand\n" +
		"Max workers: 20\n" +
		"Max executions: 100\n" +
		"Max duration: 15m\n" +
		"Launcher: ecs\n" +
		"Directory: /app\n" +
		"Docker host: tcp://d\n" +
		"Namespace: ns\n" +
		"API server: https://k (no verify)\n" +
		"Service account: sa\n" +
		"Image pull policy: Always\n" +
		"Token secret: tok\n" +
		"Function: fn\n" +
		"Qualifier: live\n" +
		"Cluster: c\n" +
		"Task definition: td\n" +
		"Region: eu-west-2\n" +
		"Container: worker\n" +
		"Launch type: FARGATE\n" +
		"Subnets: s1, s2\n" +
		"Security groups: g1\n" +
		"Public IP: yes\n" +
		"Platform version: 1.4\n" +
		"Credentials:\n" +
		"  Access key ID: <aws-id>\n" +
		"  Secret access key: <aws-key>\n" +
		"Role ARN: arn:r\n" +
		"Role external ID: x\n" +
		"Endpoint: http://e\n" +
		"Engine host: old.example.com (https)\n" +
		"Adapter: python -m coflux\n" +
		"Secret environment:\n" +
		"  KEY=<api-key>\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}
}

func TestPoolsGetOfAPoolThatIsntThereIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "pools", "get", "nope")
	if run.err == nil || run.err.Error() != "failed to get pool 'nope': not_found" {
		t.Errorf("err = %v", run.err)
	}
	// Nor is one that's been deleted, whose workers are still told of.
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/gone", map[string]any{
		"pool":    nil,
		"workers": map[string]any{"w1": map[string]any{"deactivatedAt": 1}},
	})
	run = runCLI(t, engine, "pools", "get", "gone")
	if run.err == nil || run.err.Error() != "failed to get pool 'gone': not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsCreateSendsThePool(t *testing.T) {
	engine := capturedEngine(t)
	engine.Handle("POST", "/api/create_pool", enginetest.Response{Status: http.StatusNoContent})

	got := mustRunCLI(t, engine, "pools", "create", "gpu", "--type", "docker",
		"--set", "image=app:1", "--set", "concurrency=4", "--set", "env.A=1",
		"--set", "idleTimeout=5m", "--modules", "test", "--provides", "gpu:A100", "--provides", "fast", "--accepts", "team:ml")
	if got != "Created pool 'gpu'.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/create_pool").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"poolName":    "gpu",
		"pool": map[string]any{
			"modules":       []any{"test"},
			"provides":      map[string]any{"gpu": []any{"A100"}, "fast": true},
			"accepts":       map[string]any{"team": []any{"ml"}},
			"idleTimeoutMs": float64(300000),
			"launcher":      map[string]any{"type": "docker", "image": "app:1", "concurrency": float64(4), "env": map[string]any{"A": "1"}},
		},
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestPoolsCreateMakesTheWorkspaceIfNeeded(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/create_workspace", fixture(t, "create_workspace"))
	engine.Handle("POST", "/api/create_pool", enginetest.Response{Status: http.StatusNoContent})

	mustRunCLI(t, engine, "pools", "create", "p", "--type", "process", "-w", "staging")
	if body := engine.Only("POST", "/api/create_workspace").JSON(t); !reflect.DeepEqual(body, map[string]any{"name": "staging"}) {
		t.Errorf("create_workspace request = %v", body)
	}
	if body := engine.Only("POST", "/api/create_pool").JSON(t); body["workspaceId"] != "WxQk" {
		t.Errorf("create_pool request = %v, want it in the new workspace", body)
	}
}

func TestPoolsCreateRefusesWhatItCantSend(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{"no type", []string{"p"}, `at least one of the flags in the group [type from] is required`},
		{"a type and a pool to make it from", []string{"p", "--type", "docker", "--from", "q"}, `if any flags in the group [type from] are set none of the others can be; [from type] were all set`},
		{"something unset of nothing", []string{"p", "--type", "docker", "--unset", "image"}, `--unset is for a pool made from another (--from)`},
		{"an unknown field", []string{"p", "--type", "docker", "--set", "colour=red"}, `unknown field "colour"`},
		{"no value", []string{"p", "--type", "docker", "--set", "image"}, `invalid --set value "image": must be key=value`},
		{"a bare number for a duration", []string{"p", "--type", "docker", "--set", "idleTimeout=300"}, `--set idleTimeout: invalid duration "300"`},
		{"a negative duration", []string{"p", "--type", "docker", "--set", "maxDuration=-1s"}, `--set maxDuration: duration "-1s" must not be negative`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := capturedEngine(t)
			run := runCLI(t, engine, append([]string{"pools", "create"}, tt.args...)...)
			if run.err == nil || !strings.HasPrefix(run.err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want %q", run.err, tt.wantErr)
			}
			if len(engine.Received("POST", "/api/create_pool")) != 0 {
				t.Errorf("created it anyway")
			}
		})
	}
}

func TestPoolsCreateReportsTheEnginesRefusal(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/create_pool", http.StatusBadRequest, map[string]any{
		"error": "bad_request", "details": map[string]any{"pool": map[string]any{"launcher": map[string]any{"region": "required", "cluster": "required"}}},
	})
	run := runCLI(t, engine, "pools", "create", "p", "--type", "ecs")
	if want := "bad_request\n  pool.launcher.cluster: required\n  pool.launcher.region: required"; run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v, want %q", run.err, want)
	}
}

func TestPoolsUpdateSendsOnlyWhatChanges(t *testing.T) {
	engine := capturedEngine(t)
	engine.Handle("POST", "/api/update_pool", enginetest.Response{Status: http.StatusNoContent})

	got := mustRunCLI(t, engine, "pools", "update", "gpu", "--set", "image=app:2", "--unset", "env.OLD",
		"--unset", "idleTimeout", "--set", "launchPolicy=demand", "--no-accepts")
	if got != "Updated pool 'gpu'.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/update_pool").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"poolName":    "gpu",
		"pool": map[string]any{
			"idleTimeoutMs": nil,
			"launchPolicy":  "demand",
			"accepts":       nil,
			"launcher":      map[string]any{"image": "app:2", "env": map[string]any{"OLD": nil}},
		},
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestPoolsUpdateWithNothingToChangeIsAnError(t *testing.T) {
	engine := capturedEngine(t)
	run := runCLI(t, engine, "pools", "update", "gpu")
	if run.err == nil || !strings.HasPrefix(run.err.Error(), "no changes specified") {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Received("POST", "/api/update_pool")) != 0 {
		t.Errorf("asked the engine anyway")
	}
}

func TestPoolsUpdateReportsTheEnginesRefusal(t *testing.T) {
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/update_pool", http.StatusNotFound, map[string]any{"error": "not_found"})
	run := runCLI(t, engine, "pools", "update", "nope", "--set", "image=app:2")
	if run.err == nil || run.err.Error() != "not_found" {
		t.Errorf("err = %v", run.err)
	}
	if strings.Contains(run.stdout, "Updated") {
		t.Errorf("output = %q", run.stdout)
	}
}

// The engine asks a launcher before a save that would have a pool launch
// something else, and refuses one that wouldn't launch.
func TestPoolsSavesAreRefusedForWhatWouldntLaunchUnlessTheyreNotChecked(t *testing.T) {
	wont := map[string]any{"error": "check_failed", "details": map[string]any{"pools": map[string]any{
		"gpu": map[string]any{"error": "launch_image_not_found", "detail": "No such image: app:2\nPull it first"},
	}}}
	want := "pool 'gpu' wouldn't launch: launch_image_not_found\n" +
		"  No such image: app:2\n" +
		"  Pull it first\n" +
		"Nothing was changed. Use --no-check to save it anyway."
	tests := []struct {
		endpoint string
		args     []string
	}{
		{"/api/create_pool", []string{"pools", "create", "gpu", "--type", "docker", "--set", "image=app:2"}},
		{"/api/update_pool", []string{"pools", "update", "gpu", "--set", "image=app:2"}},
		{"/api/enable_pool", []string{"pools", "enable", "gpu"}},
		{"/api/update_pools", []string{"pools", "import", writeFile(t, importedPools), "--yes"}},
	}
	for _, tt := range tests {
		t.Run(tt.endpoint, func(t *testing.T) {
			engine := importEngine(t)
			engine.Fail("POST", tt.endpoint, http.StatusUnprocessableEntity, wont)
			if run := runCLI(t, engine, tt.args...); run.err == nil || run.err.Error() != want {
				t.Errorf("err = %v", run.err)
			}
			if body := engine.Only("POST", tt.endpoint).JSON(t); body["check"] != nil {
				t.Errorf("request = %v, want it checked", body)
			}

			engine = importEngine(t)
			engine.Handle("POST", tt.endpoint, enginetest.Response{Status: http.StatusNoContent})
			if run := runCLI(t, engine, append(tt.args, "--no-check")...); run.err != nil || run.stderr != "" {
				t.Errorf("run = %+v", run)
			}
			if body := engine.Only("POST", tt.endpoint).JSON(t); body["check"] != false {
				t.Errorf("request = %v, want it not checked", body)
			}
		})
	}
}

func TestPoolsSavedWithoutACheckSaySo(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/update_pool", map[string]any{"warnings": []any{
		map[string]any{"pool": "gpu", "code": "check_unavailable", "error": "launch_request_failed", "detail": "No reply"},
		map[string]any{"pool": "cpu", "code": "check_unavailable"},
	}})
	run := runCLI(t, engine, "pools", "update", "gpu", "--set", "image=app:2")
	if run.err != nil || run.stdout != "Updated pool 'gpu'.\n" {
		t.Errorf("run = %+v", run)
	}
	want := "warning: pool 'gpu' wasn't checked: its launcher couldn't be asked (launch_request_failed: No reply)\n" +
		"warning: pool 'cpu' wasn't checked: its launcher couldn't be asked\n"
	if run.stderr != want {
		t.Errorf("stderr = %q", run.stderr)
	}
}

// poolVersions is what get_pool_versions gives of a pool, newest first.
func poolVersions(versions ...map[string]any) map[string]any {
	listed := make([]any, len(versions))
	for i, version := range versions {
		listed[i] = version
	}
	return map[string]any{"versions": listed}
}

func poolVersion(number int, change string, more map[string]any) map[string]any {
	version := map[string]any{
		"version": number, "createdAt": 1796471000000 + int64(number)*60000, "createdBy": nil,
		"change": change, "restoredFrom": nil, "changes": []any{},
		"pool": map[string]any{
			"modules": []any{"test"}, "provides": map[string]any{}, "accepts": map[string]any{},
			"launcher": map[string]any{"type": "docker", "image": fmt.Sprintf("app:%d", number)},
			"version":  number,
		},
	}
	for key, value := range more {
		version[key] = value
	}
	return version
}

func TestPoolsVersionsListsEachWithWhatItChanged(t *testing.T) {
	engine := capturedEngine(t)
	change := func(path string, before, after any) map[string]any {
		return map[string]any{"path": path, "before": before, "after": after}
	}
	engine.Reply("POST", "/api/get_pool_versions", poolVersions(
		poolVersion(10, "restored", map[string]any{
			"restoredFrom": 7,
			"changes":      []any{change("launcher.image", "app:9", "app:7")},
			"states": []any{
				map[string]any{"state": "active", "createdAt": 1796471000000 + int64(12)*60000, "createdBy": nil},
				map[string]any{"state": "disabled", "createdAt": 1796471000000 + int64(11)*60000, "createdBy": map[string]any{"type": "token", "externalId": "deploy"}},
			},
		}),
		poolVersion(9, "updated", map[string]any{
			"createdBy": map[string]any{"type": "user", "externalId": "joe"},
			"changes": []any{
				change("idleTimeoutMs", 5000.0, 300000.0),
				change("launcher.env.A", nil, "1"),
				change("maxWorkers", 5.0, nil),
				change("launcher.image", "app:7", "app:9"),
				change("provides", map[string]any{}, map[string]any{"gpu": true}),
			},
		}),
		poolVersion(8, "created", map[string]any{"createdBy": map[string]any{"type": "token", "externalId": "deploy"}}),
		poolVersion(7, "deleted", map[string]any{"pool": nil}),
	))

	// Each time it was enabled or disabled is listed after the version it was
	// at, without a number of its own.
	got := lines(plainText(mustRunCLI(t, engine, "pools", "versions", "gpu")))
	want := []string{
		"Version  When                     By            Change",
		"         2026-12-05 11:55:20 UTC  -             enabled",
		"         2026-12-05 11:54:20 UTC  token deploy  disabled",
		"10       2026-12-05 11:53:20 UTC  -             restored from 7: image: app:9 → app:7",
		"9        2026-12-05 11:52:20 UTC  user joe      idleTimeout: 5s → 5m, env.A set to 1, maxWorkers unset (was 5), and 2 more",
		"8        2026-12-05 11:51:20 UTC  token deploy  created",
		"7        2026-12-05 11:50:20 UTC  -             deleted",
		"(6 earlier; --limit for more)",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	body := engine.Only("POST", "/api/get_pool_versions").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu", "limit": 50.0}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	engine = capturedEngine(t)
	engine.Reply("POST", "/api/get_pool_versions", poolVersions(poolVersion(1, "created", nil)))
	if got := lines(plainText(mustRunCLI(t, engine, "pools", "versions", "gpu", "--limit", "5"))); len(got) != 2 || !strings.HasSuffix(got[1], "created") {
		t.Errorf("output = %q", got)
	}
	if body := engine.Only("POST", "/api/get_pool_versions").JSON(t); body["limit"] != 5.0 {
		t.Errorf("request = %v", body)
	}

	engine = capturedEngine(t)
	engine.Fail("POST", "/api/get_pool_versions", http.StatusNotFound, fixture(t, "error_not_found"))
	if run := runCLI(t, engine, "pools", "versions", "nope"); run.err == nil || run.err.Error() != "failed to get pool 'nope': not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsGetAndExportAtAVersion(t *testing.T) {
	engine := importEngine(t)
	engine.Reply("POST", "/api/get_pool_versions", poolVersions(poolVersion(7, "updated", nil)))
	got := mustRunCLI(t, engine, "pools", "get", "gpu@7")
	// (Without a state, which a version doesn't have.)
	want := "Version: 7\nModules: test\nLauncher: docker\nImage: app:7\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}
	// The one version, by asking for what's below the next.
	body := engine.Only("POST", "/api/get_pool_versions").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu", "limit": 1.0, "before": 8.0}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	// Exported, it's as it was then, in place of what it is now.
	got = mustRunCLI(t, engine, "pools", "export", "--only", "gpu@7")
	want = "[gpu]\nmodules = [\"test\"]\n[gpu.launcher]\nimage = \"app:7\"\ntype = \"docker\"\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	for arg, want := range map[string]string{
		"gpu@6": "pool 'gpu' has no version 6",
		"gpu@x": "invalid pool version 'gpu@x' (expected <name>@<version>, such as mypool@7)",
		"gpu@0": "invalid pool version 'gpu@0' (expected <name>@<version>, such as mypool@7)",
		"@3":    "invalid pool version '@3' (expected <name>@<version>, such as mypool@7)",
	} {
		if run := runCLI(t, engine, "pools", "get", arg); run.err == nil || run.err.Error() != want {
			t.Errorf("%s: err = %v", arg, run.err)
		}
	}
	engine = capturedEngine(t)
	engine.Reply("POST", "/api/get_pool_versions", poolVersions(poolVersion(7, "deleted", map[string]any{"pool": nil})))
	if run := runCLI(t, engine, "pools", "get", "gpu@7"); run.err == nil || run.err.Error() != "pool 'gpu' was deleted at version 7" {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsRestorePutsAPoolBackToAVersion(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/restore_pool", map[string]any{"version": 10, "changed": true})
	if got := mustRunCLI(t, engine, "pools", "restore", "gpu@7"); got != "Restored pool 'gpu' to version 7, as version 10.\n" {
		t.Errorf("output = %q", got)
	}
	body := engine.Only("POST", "/api/restore_pool").JSON(t)
	if want := map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu", "version": 7.0}; !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	// Unchecked if asked, and saying so where it wasn't checked regardless.
	engine = capturedEngine(t)
	engine.Reply("POST", "/api/restore_pool", map[string]any{"version": 10, "changed": true, "warnings": []any{
		map[string]any{"pool": "gpu", "code": "check_unavailable"},
	}})
	run := runCLI(t, engine, "pools", "restore", "gpu@7", "--no-check")
	if run.err != nil || run.stderr != "warning: pool 'gpu' wasn't checked: its launcher couldn't be asked\n" {
		t.Errorf("run = %+v", run)
	}
	if body := engine.Only("POST", "/api/restore_pool").JSON(t); body["check"] != false {
		t.Errorf("request = %v", body)
	}

	engine = capturedEngine(t)
	engine.Reply("POST", "/api/restore_pool", map[string]any{"version": 9, "changed": false})
	if got := mustRunCLI(t, engine, "pools", "restore", "gpu@7"); got != "Pool 'gpu' is already as it was at version 7.\n" {
		t.Errorf("output = %q", got)
	}

	refusals := []struct {
		status int
		body   map[string]any
		want   string
	}{
		{http.StatusNotFound, fixture(t, "error_not_found"), "pool 'gpu' has no version 7"},
		{http.StatusConflict, map[string]any{"error": "version_deleted"}, "pool 'gpu' was deleted at version 7, which isn't something to restore it to"},
		{http.StatusUnprocessableEntity, map[string]any{"error": "check_failed", "details": map[string]any{"pools": map[string]any{
			"gpu": map[string]any{"error": "launch_image_not_found", "detail": "No such image: app:7"},
		}}}, "pool 'gpu' wouldn't launch: launch_image_not_found\n  No such image: app:7\nNothing was changed. Use --no-check to save it anyway."},
	}
	for _, tt := range refusals {
		engine = capturedEngine(t)
		engine.Fail("POST", "/api/restore_pool", tt.status, tt.body)
		if run := runCLI(t, engine, "pools", "restore", "gpu@7"); run.err == nil || run.err.Error() != tt.want {
			t.Errorf("err = %v, want %s", run.err, tt.want)
		}
	}

	// Which version has to be said.
	engine = capturedEngine(t)
	want := "which version of 'gpu' to restore isn't given (as gpu@<version>; see 'coflux pools versions gpu')"
	if run := runCLI(t, engine, "pools", "restore", "gpu"); run.err == nil || run.err.Error() != want {
		t.Errorf("err = %v", run.err)
	}
	if len(engine.Received("POST", "/api/restore_pool")) != 0 {
		t.Error("asked for all the same")
	}
}

func TestPoolsCreateFromAnotherPool(t *testing.T) {
	engine := capturedEngine(t)
	engine.Handle("POST", "/api/create_pool", enginetest.Response{Status: http.StatusNoContent})
	got := mustRunCLI(t, engine, "pools", "create", "staging", "--from", "gpu@7",
		"--set", "image=app:staging", "--set", "env.A=1", "--unset", "maxWorkers", "--modules", "other")
	if got != "Created pool 'staging', from 'gpu@7'.\n" {
		t.Errorf("output = %q", got)
	}
	// What's given is sent as changes to it, as an update's are.
	body := engine.Only("POST", "/api/create_pool").JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"poolName":    "staging",
		"from":        map[string]any{"poolName": "gpu", "version": 7.0},
		"pool": map[string]any{
			"modules":    []any{"other"},
			"maxWorkers": nil,
			"launcher":   map[string]any{"image": "app:staging", "env": map[string]any{"A": "1"}},
		},
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}

	// As it is now, with nothing different.
	engine = capturedEngine(t)
	engine.Handle("POST", "/api/create_pool", enginetest.Response{Status: http.StatusNoContent})
	mustRunCLI(t, engine, "pools", "create", "copy", "--from", "gpu", "--no-check")
	body = engine.Only("POST", "/api/create_pool").JSON(t)
	if !reflect.DeepEqual(body["from"], map[string]any{"poolName": "gpu"}) || body["check"] != false {
		t.Errorf("request = %v", body)
	}

	refusals := []struct {
		from   string
		status int
		body   map[string]any
		want   string
	}{
		{"gpu", http.StatusNotFound, map[string]any{"error": "not_found", "details": map[string]any{"from": "not_found"}}, "pool 'gpu' not found"},
		{"gpu@7", http.StatusNotFound, map[string]any{"error": "not_found", "details": map[string]any{"from": "not_found"}}, "pool 'gpu' has no version 7"},
		{"gpu@7", http.StatusConflict, map[string]any{"error": "version_deleted"}, "pool 'gpu' was deleted at version 7"},
		{"gpu", http.StatusConflict, map[string]any{"error": "already_exists"}, "already_exists"},
	}
	for _, tt := range refusals {
		engine = capturedEngine(t)
		engine.Fail("POST", "/api/create_pool", tt.status, tt.body)
		if run := runCLI(t, engine, "pools", "create", "copy", "--from", tt.from); run.err == nil || run.err.Error() != tt.want {
			t.Errorf("err = %v, want %s", run.err, tt.want)
		}
	}
}

func TestPoolsDeleteDisableAndEnable(t *testing.T) {
	tests := []struct {
		command  string
		endpoint string
		wantBody map[string]any
		wantOut  string
	}{
		{"delete", "/api/update_pool", map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu", "pool": nil}, "Deleted pool 'gpu'.\n"},
		{"disable", "/api/disable_pool", map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu"}, "Disabled pool 'gpu'.\n"},
		{"enable", "/api/enable_pool", map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu"}, "Enabled pool 'gpu'.\n"},
		{"restart", "/api/restart_pool", map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu"}, "Restarted pool 'gpu'.\n"},
	}
	for _, tt := range tests {
		t.Run(tt.command, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Handle("POST", tt.endpoint, enginetest.Response{Status: http.StatusNoContent})
			if got := mustRunCLI(t, engine, "pools", tt.command, "gpu"); got != tt.wantOut {
				t.Errorf("output = %q", got)
			}
			if body := engine.Only("POST", tt.endpoint).JSON(t); !reflect.DeepEqual(body, tt.wantBody) {
				t.Errorf("request = %v, want %v", body, tt.wantBody)
			}

			engine = capturedEngine(t)
			engine.Fail("POST", tt.endpoint, http.StatusNotFound, fixture(t, "error_not_found"))
			if run := runCLI(t, engine, "pools", tt.command, "gpu"); run.err == nil || run.err.Error() != "not_found" {
				t.Errorf("err = %v", run.err)
			}
		})
	}
}

func TestPoolsDrainAndUndrainAWorker(t *testing.T) {
	want := map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu", "workerId": "Wrun"}
	tests := []struct {
		command  string
		endpoint string
		wantOut  string
	}{
		{"drain", "/api/drain_worker", "Draining worker 'Wrun' of pool 'gpu'.\n"},
		{"undrain", "/api/undrain_worker", "Undrained worker 'Wrun' of pool 'gpu'.\n"},
	}
	for _, tt := range tests {
		t.Run(tt.command, func(t *testing.T) {
			engine := capturedEngine(t)
			engine.Handle("POST", tt.endpoint, enginetest.Response{Status: http.StatusNoContent})
			if got := mustRunCLI(t, engine, "pools", tt.command, "gpu", "Wrun"); got != tt.wantOut {
				t.Errorf("output = %q", got)
			}
			if body := engine.Only("POST", tt.endpoint).JSON(t); !reflect.DeepEqual(body, want) {
				t.Errorf("request = %v, want %v", body, want)
			}

			engine = capturedEngine(t)
			engine.Fail("POST", tt.endpoint, http.StatusNotFound, fixture(t, "error_not_found"))
			if run := runCLI(t, engine, "pools", tt.command, "gpu", "Wrun"); run.err == nil || run.err.Error() != "not_found" {
				t.Errorf("err = %v", run.err)
			}
		})
	}

	// A worker that's been asked to stop can't be undrained, and says why.
	engine := capturedEngine(t)
	engine.Fail("POST", "/api/undrain_worker", http.StatusConflict, map[string]any{
		"error":   "stopping",
		"details": map[string]any{"message": "The worker has already been asked to stop"},
	})
	run := runCLI(t, engine, "pools", "undrain", "gpu", "Wrun")
	if run.err == nil || !strings.HasPrefix(run.err.Error(), "stopping") || !strings.Contains(run.err.Error(), "already been asked to stop") {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsCheckSaysWhatTheLauncherFoundAndWarns(t *testing.T) {
	engine := capturedEngine(t)
	engine.Reply("POST", "/api/check_pool", map[string]any{
		"ok":     true,
		"error":  nil,
		"detail": "Task definition worker:3, container worker, cluster coflux",
		"warnings": []any{
			map[string]any{"code": "engine_host_local", "detail": "localhost:7777"},
			map[string]any{"code": "something_new"},
		},
	})
	got := lines(plainText(mustRunCLI(t, engine, "pools", "check", "gpu")))
	want := []string{
		"✓ Pool 'gpu' can launch workers.",
		"  Task definition worker:3, container worker, cluster coflux",
		"! Workers will connect to localhost:7777, which they can't reach from where they run. Set the pool's engineHost.",
		"! something_new",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	body := engine.Only("POST", "/api/check_pool").JSON(t)
	if want := (map[string]any{"workspaceId": capturedWorkspace, "poolName": "gpu"}); !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestPoolsCheckFailsWithTheErrorALaunchWouldHave(t *testing.T) {
	engine := capturedEngine(t)
	check := map[string]any{
		"ok":       false,
		"error":    "launch_cluster_not_found",
		"detail":   nil,
		"warnings": []any{map[string]any{"code": "pool_disabled"}},
	}
	engine.Reply("POST", "/api/check_pool", check)
	// Exits with an error, having said what it was.
	run := runCLI(t, engine, "pools", "check", "gpu")
	if run.err != exitStatus(1) {
		t.Errorf("err = %v", run.err)
	}
	want := []string{
		"✗ Pool 'gpu' can't launch workers: launch_cluster_not_found",
		"! The pool is disabled, so it won't launch anything.",
	}
	if got := lines(plainText(run.stdout)); !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	engine = capturedEngine(t)
	engine.Reply("POST", "/api/check_pool", check)
	run = runCLI(t, engine, "pools", "check", "gpu", "-o", "json")
	var got map[string]any
	if err := json.Unmarshal([]byte(run.stdout), &got); err != nil {
		t.Fatal(err)
	}
	if got["ok"] != false || got["error"] != "launch_cluster_not_found" || run.err != exitStatus(1) {
		t.Errorf("output = %v, err = %v", got, run.err)
	}

	engine = capturedEngine(t)
	engine.Fail("POST", "/api/check_pool", http.StatusNotFound, fixture(t, "error_not_found"))
	if run := runCLI(t, engine, "pools", "check", "gpu"); run.err == nil || run.err.Error() != "not_found" {
		t.Errorf("err = %v", run.err)
	}
}

func workersEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	engine.Topic("workspaces/"+capturedWorkspace+"/pools/gpu", map[string]any{
		"pool": fixture(t, "pool")["pool"],
		"workers": map[string]any{
			"Wrun": map[string]any{"startingAt": 1795984700000.0, "startedAt": 1795984701000.0, "connected": true, "state": "active", "poolVersion": 3.0},
			"Wout": map[string]any{"startingAt": 1795984650000.0, "startedAt": 1795984651000.0, "connected": true, "state": "draining", "poolVersion": 2.0, "sessionId": "Sout", "executions": 4.0},
			"Wbad": map[string]any{"startingAt": 1795984600000.0, "startError": "no image", "deactivatedAt": 1795984602000.0, "logs": "pulling...\nfailed"},
			"Wold": map[string]any{"startingAt": 1795984500000.0, "startedAt": 1795984501000.0, "stoppingAt": 1795984550000.0, "stoppedAt": 1795984560000.0, "deactivatedAt": 1795984560000.0, "connected": false},
		},
	})
	return engine
}

func TestPoolsWorkersListsNewestFirst(t *testing.T) {
	engine := workersEngine(t)
	got := lines(plainText(mustRunCLI(t, engine, "pools", "workers", "gpu")))
	want := []string{
		"2026-11-29 20:38:21 UTC  Wrun  v3  ◆ Running",
		"2026-11-29 20:37:31 UTC  Wout  v2  ◆ Draining",
		"2026-11-29 20:36:42 UTC  Wbad  ✗ Failed  no image",
		"2026-11-29 20:36:00 UTC  Wold  ◇ Stopped",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	var workers map[string]any
	if err := json.Unmarshal([]byte(mustRunCLI(t, engine, "pools", "workers", "gpu", "-o", "json")), &workers); err != nil {
		t.Fatal(err)
	}
	if len(workers) != 4 {
		t.Errorf("workers = %v", workers)
	}

	engine = poolsEngine(t)
	if got := plainText(mustRunCLI(t, engine, "pools", "workers", "gpu")); got != "No workers.\n" {
		t.Errorf("output = %q", got)
	}
}

func TestPoolsWorkersShowsOne(t *testing.T) {
	engine := workersEngine(t)
	got := plainText(mustRunCLI(t, engine, "pools", "workers", "gpu", "Wbad"))
	want := "Status:         ✗ Failed  no image\n" +
		"Starting at:    2026-11-29 20:36:40 UTC\n" +
		"Deactivated at: 2026-11-29 20:36:42 UTC\n" +
		"\nLogs:\npulling...\nfailed\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	got = plainText(mustRunCLI(t, engine, "pools", "workers", "gpu", "Wold"))
	want = "Status:         ◇ Stopped\n" +
		"Starting at:    2026-11-29 20:35:00 UTC\n" +
		"Started at:     2026-11-29 20:35:01 UTC\n" +
		"Stopping at:    2026-11-29 20:35:50 UTC\n" +
		"Stopped at:     2026-11-29 20:36:00 UTC\n" +
		"Deactivated at: 2026-11-29 20:36:00 UTC\n" +
		"Connected:      false\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	got = plainText(mustRunCLI(t, engine, "pools", "workers", "gpu", "Wout"))
	want = "Status:         ◆ Draining\n" +
		"Starting at:    2026-11-29 20:37:30 UTC\n" +
		"Started at:     2026-11-29 20:37:31 UTC\n" +
		"Connected:      true\n" +
		"Pool version:   2\n" +
		"Session:        Sout\n" +
		"Executions:     4\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	if run := runCLI(t, engine, "pools", "workers", "gpu", "Wnone"); run.err == nil || run.err.Error() != "worker 'Wnone' not found" {
		t.Errorf("err = %v", run.err)
	}
	if run := runCLI(t, engine, "pools", "workers", "other"); run.err == nil || run.err.Error() != "pool 'other' not found" {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsLaunchesStillWorksWithAWarning(t *testing.T) {
	engine := workersEngine(t)
	run := runCLI(t, engine, "pools", "launches", "gpu")
	if run.err != nil || run.stdout != mustRunCLI(t, engine, "pools", "workers", "gpu") {
		t.Errorf("run = %+v", run)
	}
	if !strings.Contains(run.stderr, "'coflux pools launches' is deprecated; use 'coflux pools workers'") {
		t.Errorf("stderr = %q", run.stderr)
	}
	if run := runCLI(t, engine, "pools", "workers", "gpu"); run.stderr != "" {
		t.Errorf("stderr = %q", run.stderr)
	}
}

func TestWorkerStatus(t *testing.T) {
	tests := []struct {
		worker     map[string]any
		wantStatus string
		wantErr    string
	}{
		{map[string]any{"startingAt": 1.0}, "starting", ""},
		{map[string]any{"startingAt": 1.0, "startError": "boom"}, "failed", "boom"},
		{map[string]any{"startedAt": 2.0}, "started", ""},
		{map[string]any{"startedAt": 2.0, "connected": true}, "running", ""},
		{map[string]any{"startedAt": 2.0, "stoppingAt": 3.0}, "stopping", ""},
		{map[string]any{"deactivatedAt": 4.0}, "stopped", ""},
		{map[string]any{"deactivatedAt": 4.0, "error": "lost"}, "failed", "lost"},
		{map[string]any{}, "unknown", ""},
	}
	for _, tt := range tests {
		status, errMsg, _ := workerStatus(tt.worker)
		if status != tt.wantStatus || errMsg != tt.wantErr {
			t.Errorf("workerStatus(%v) = %q, %q, want %q, %q", tt.worker, status, errMsg, tt.wantStatus, tt.wantErr)
		}
	}
}

func TestPoolsExportWritesTOML(t *testing.T) {
	engine := capturedEngine(t)
	getPools := fixture(t, "get_pools")
	engine.Handle("POST", "/api/get_pools", enginetest.Response{
		Status: http.StatusOK, Body: getPools["body"], Header: http.Header{"Etag": {getPools["etag"].(string)}},
	})

	got := mustRunCLI(t, engine, "pools", "export")
	want := "[gpu]\n" +
		"idle_timeout = \"5m\"\n" +
		"modules = [\"test\"]\n" +
		"provides = {gpu = [\"A100\"]}\n" +
		"[gpu.launcher]\n" +
		"concurrency = 4\n" +
		"env = {A = \"1\", B = \"2\"}\n" +
		"image = \"app:1\"\n" +
		"type = \"docker\"\n"
	if got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}

	path := filepath.Join(t.TempDir(), "pools.toml")
	run := runCLI(t, engine, "pools", "export", "--only", "gpu,other", "-o", path)
	if run.err != nil || run.stdout != "" || run.stderr != "Exported 1 pool(s) to "+path+"\n" {
		t.Errorf("run = %+v", run)
	}
	if content, err := os.ReadFile(path); err != nil || string(content) != want {
		t.Errorf("file = %q, %v", content, err)
	}

	if got := mustRunCLI(t, engine, "pools", "export", "--only", "other"); got != "" {
		t.Errorf("output = %q, want nothing", got)
	}
}

// importEngine is a fake engine whose workspace has the captured gpu pool.
func importEngine(t *testing.T) *enginetest.Engine {
	engine := capturedEngine(t)
	getPools := fixture(t, "get_pools")
	engine.Handle("POST", "/api/get_pools", enginetest.Response{
		Status: http.StatusOK, Body: getPools["body"], Header: http.Header{"Etag": {getPools["etag"].(string)}},
	})
	engine.Handle("POST", "/api/update_pools", enginetest.Response{Status: http.StatusNoContent})
	return engine
}

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pools.toml")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

const importedPools = `
[gpu]
modules = ["test"]
provides = {gpu = ["A100", "H100"]}
idle_timeout = "10m"

[gpu.launcher]
type = "docker"
image = "app:2"
concurrency = 4
env = {A = "1"}

[cpu]
launcher = {type = "process", directory = "/app"}
`

func TestPoolsImportShowsWhatWouldChange(t *testing.T) {
	engine := importEngine(t)
	got := lines(plainText(mustRunCLI(t, engine, "pools", "import", writeFile(t, importedPools), "--dry-run")))
	want := []string{
		"",
		"  + cpu (create)",
		"    launcher.directory: /app",
		"    launcher.type: process",
		"",
		"  ~ gpu (update)",
		"    ~ provides: {gpu=[A100]} -> {gpu=[A100 H100]}",
		"    ~ idleTimeout: 5m -> 10m",
		"    - launcher.env.B: 2",
		"    ~ launcher.image: app:1 -> app:2",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if len(engine.Received("POST", "/api/update_pools")) != 0 {
		t.Errorf("applied a dry run")
	}
}

func TestPoolsImportShowsAChangeToAnyPoolSetting(t *testing.T) {
	engine := importEngine(t)
	got := lines(plainText(mustRunCLI(t, engine, "pools", "import", "--dry-run", writeFile(t, `
[gpu]
modules = ["test"]
provides = {gpu = ["A100"]}
idle_timeout = "5m"
launch_policy = "demand"
max_workers = 3
max_executions = 10
max_duration = "1h"
[gpu.launcher]
type = "docker"
image = "app:1"
concurrency = 4
env = {A = "1", B = "2"}
`))))
	want := []string{
		"",
		"  ~ gpu (update)",
		"    + launchPolicy: demand",
		"    + maxWorkers: 3",
		"    + maxExecutions: 10",
		"    + maxDuration: 1h",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestPoolsImportShowsATagWithAnyValue(t *testing.T) {
	engine := importEngine(t)
	got := lines(plainText(mustRunCLI(t, engine, "pools", "import", "--dry-run", "--only", "gpu", writeFile(t, `
[gpu]
modules = ["test"]
provides = {gpu = true, old = false}
idle_timeout = "5m"
[gpu.launcher]
type = "docker"
image = "app:1"
concurrency = 4
env = {A = "1", B = "2"}
`))))
	want := []string{
		"",
		"  ~ gpu (update)",
		"    ~ provides: {gpu=[A100]} -> {gpu=true}",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestPoolsImportAppliesTheFileWithTheVersionItWasPlannedAgainst(t *testing.T) {
	engine := importEngine(t)
	out := plainText(mustRunCLI(t, engine, "pools", "import", writeFile(t, importedPools), "--yes"))
	if !strings.HasSuffix(out, "Applied: 1 created, 1 updated.\n") {
		t.Errorf("output = %q", out)
	}
	request := engine.Only("POST", "/api/update_pools")
	if got, want := request.Header.Get("If-Match"), fixture(t, "get_pools")["etag"]; got != want {
		t.Errorf("If-Match = %q, want %q", got, want)
	}
	body := request.JSON(t)
	want := map[string]any{
		"workspaceId": capturedWorkspace,
		"pools": map[string]any{
			"cpu": map[string]any{"launcher": map[string]any{"type": "process", "directory": "/app"}},
			"gpu": map[string]any{
				"modules":       []any{"test"},
				"provides":      map[string]any{"gpu": []any{"A100", "H100"}},
				"idleTimeoutMs": float64(600000),
				"launcher":      map[string]any{"type": "docker", "image": "app:2", "concurrency": float64(4), "env": map[string]any{"A": "1"}},
			},
		},
	}
	if !reflect.DeepEqual(body, want) {
		t.Errorf("request = %v, want %v", body, want)
	}
}

func TestPoolsImportOfSomePoolsLeavesTheRest(t *testing.T) {
	engine := importEngine(t)
	out := plainText(mustRunCLI(t, engine, "pools", "import", writeFile(t, importedPools), "--yes", "--only", "cpu"))
	if !strings.HasSuffix(out, "Applied: 1 created.\n") {
		t.Errorf("output = %q", out)
	}
	pools := engine.Only("POST", "/api/update_pools").JSON(t)["pools"].(map[string]any)
	if want := fixture(t, "get_pools")["body"].(map[string]any)["gpu"]; !reflect.DeepEqual(pools["gpu"], want) {
		t.Errorf("gpu = %v, want it as it was", pools["gpu"])
	}
}

func TestPoolsImportDeletesWhatTheFileLeavesOut(t *testing.T) {
	engine := importEngine(t)
	out := plainText(mustRunCLI(t, engine, "pools", "import", writeFile(t, "[cpu]\nlauncher = {type = \"process\"}\n"), "--yes"))
	if !strings.Contains(out, "  - gpu (delete)\n") || !strings.HasSuffix(out, "Applied: 1 created, 1 deleted.\n") {
		t.Errorf("output = %q", out)
	}
}

func TestPoolsImportReplacesAPoolWhoseLauncherTypeChanges(t *testing.T) {
	engine := importEngine(t)
	out := plainText(mustRunCLI(t, engine, "pools", "import", writeFile(t, "[gpu]\nmodules = [\"test\"]\nlauncher = {type = \"process\"}\n"), "--yes"))
	if !strings.Contains(out, "  ~ gpu (replace — launcher type changed)\n    Before:\n") || !strings.HasSuffix(out, "Applied: 1 replaced.\n") {
		t.Errorf("output = %q", out)
	}
}

func TestPoolsImportWithNothingToChange(t *testing.T) {
	engine := importEngine(t)
	content := mustRunCLI(t, engine, "pools", "export")
	if got := mustRunCLI(t, engine, "pools", "import", writeFile(t, content), "--yes"); got != "No changes.\n" {
		t.Errorf("output = %q", got)
	}
	if len(engine.Received("POST", "/api/update_pools")) != 0 {
		t.Errorf("applied nothing")
	}
}

func TestPoolsImportAsksFirst(t *testing.T) {
	tests := []struct {
		answer  string
		applied bool
	}{
		{"y\n", true},
		{"yes\n", true},
		{"\n", false},
		{"no\n", false},
	}
	for _, tt := range tests {
		engine := importEngine(t)
		run := runCLIWith(t, engine, cliOptions{stdin: tt.answer}, "pools", "import", writeFile(t, importedPools))
		if run.err != nil {
			t.Fatal(run.err)
		}
		applied := len(engine.Received("POST", "/api/update_pools")) == 1
		if applied != tt.applied || strings.Contains(run.stdout, "Cancelled.") == tt.applied {
			t.Errorf("%q: applied = %v, output = %q", tt.answer, applied, run.stdout)
		}
	}
}

func TestPoolsImportFromStandardInput(t *testing.T) {
	engine := importEngine(t)
	run := runCLIWith(t, engine, cliOptions{stdin: importedPools}, "pools", "import")
	if run.err == nil || run.err.Error() != "--yes or --dry-run is required when reading from stdin" {
		t.Errorf("err = %v", run.err)
	}

	run = runCLIWith(t, engine, cliOptions{stdin: importedPools}, "pools", "import", "--yes")
	if run.err != nil || len(engine.Received("POST", "/api/update_pools")) != 1 {
		t.Errorf("run = %+v", run)
	}
}

func TestPoolsImportThatLostARaceIsAnError(t *testing.T) {
	engine := importEngine(t)
	engine.Fail("POST", "/api/update_pools", http.StatusPreconditionFailed, map[string]any{"error": "conflict"})
	run := runCLI(t, engine, "pools", "import", writeFile(t, importedPools), "--yes")
	if run.err == nil || run.err.Error() != "pool configuration has changed since plan was generated, re-run to see updated plan" {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsImportRefusesAFileItCantRead(t *testing.T) {
	tests := []struct {
		name    string
		content string
		wantErr string
	}{
		{"not TOML", "[gpu", "failed to parse TOML"},
		{"not a table", "gpu = 1\n", "invalid pool configuration for 'gpu'"},
		{"a bad duration", "[gpu]\nidle_timeout = 5\n", `invalid pool configuration for 'gpu': idle_timeout must be a duration string`},
		{"a bad max duration", "[gpu]\nmax_duration = \"soon\"\n", `invalid pool configuration for 'gpu': max_duration: invalid duration "soon"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := importEngine(t)
			run := runCLI(t, engine, "pools", "import", writeFile(t, tt.content), "--yes")
			if run.err == nil || !strings.HasPrefix(run.err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want %q", run.err, tt.wantErr)
			}
			if len(engine.Requests()) != 0 {
				t.Errorf("asked the engine anyway")
			}
		})
	}
	engine := importEngine(t)
	if run := runCLI(t, engine, "pools", "import", filepath.Join(t.TempDir(), "absent.toml")); run.err == nil || !strings.HasPrefix(run.err.Error(), "failed to read file") {
		t.Errorf("err = %v", run.err)
	}
}

func TestPoolsImportAcceptsTheOldLayout(t *testing.T) {
	engine := importEngine(t)
	mustRunCLI(t, engine, "pools", "import", writeFile(t, "[pools.cpu]\nlauncher = {type = \"process\"}\n"), "--yes", "--only", "cpu")
	pools := engine.Only("POST", "/api/update_pools").JSON(t)["pools"].(map[string]any)
	if _, ok := pools["cpu"]; !ok {
		t.Errorf("pools = %v", pools)
	}
}

func TestPoolDurationsRoundTrip(t *testing.T) {
	for _, text := range []string{"0s", "500ms", "30s", "5m", "1h", "1h30m", "90m"} {
		ms, err := parseDurationMs(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		back, err := parseDurationMs(formatDurationMs(ms))
		if err != nil || back != ms {
			t.Errorf("%s: came back as %q", text, formatDurationMs(ms))
		}
	}
	if got := formatDurationMs(5400000); got != "1h30m" {
		t.Errorf("formatDurationMs(90m) = %q", got)
	}
}

func TestTOMLConversionKeepsEveryPoolSetting(t *testing.T) {
	api := map[string]any{
		"modules":       []any{"a"},
		"provides":      map[string]any{"gpu": []any{"A100"}},
		"accepts":       map[string]any{"team": []any{"ml"}},
		"idleTimeoutMs": float64(300000),
		"launchPolicy":  "demand",
		"maxWorkers":    float64(3),
		"maxExecutions": float64(10),
		"maxDurationMs": float64(3600000),
		"launcher": map[string]any{
			"type": "ecs", "taskDefinition": "td", "credentialsSecrets": map[string]any{"accessKeyId": "aws-id", "secretAccessKey": "aws-key"},
			"envSecrets": map[string]any{"KEY": "api-key"}, "concurrency": float64(8),
		},
	}
	toml := apiPoolToTOML(api)
	if toml["idle_timeout"] != "5m" || toml["max_duration"] != "1h" || toml["max_workers"] != int64(3) {
		t.Errorf("toml = %v", toml)
	}
	launcher := toml["launcher"].(map[string]any)
	if launcher["task_definition"] != "td" || !reflect.DeepEqual(launcher["credentials_secrets"], inlineMap{map[string]any{"accessKeyId": "aws-id", "secretAccessKey": "aws-key"}}) || launcher["concurrency"] != int64(8) {
		t.Errorf("launcher = %v", launcher)
	}
	back, err := tomlPoolToAPI(map[string]any{
		"modules": []any{"a"}, "provides": map[string]any{"gpu": []any{"A100"}},
		"accepts": map[string]any{"team": []any{"ml"}}, "idle_timeout": "5m", "launch_policy": "demand",
		"max_workers": int64(3), "max_executions": int64(10), "max_duration": "1h",
		"launcher": map[string]any{"type": "ecs", "task_definition": "td", "credentials_secrets": map[string]any{"accessKeyId": "aws-id", "secretAccessKey": "aws-key"},
			"env_secrets": map[string]any{"KEY": "api-key"}, "concurrency": int64(8)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !poolsEqual(back, api) {
		t.Errorf("round trip = %v, want %v", back, api)
	}
}

// Launcher settings that aren't strings are shown in the plan as written.
func TestPoolsImportShowsLauncherFlagsAndLists(t *testing.T) {
	engine := importEngine(t)
	got := lines(plainText(mustRunCLI(t, engine, "pools", "import", "--dry-run", "--only", "cpu", writeFile(t, `
[cpu.launcher]
type = "process"
engine_secure = true
adapter = ["python", "-m", "coflux"]
`))))
	want := []string{
		"",
		"  + cpu (create)",
		"    launcher.adapter: [python, -m, coflux]",
		"    launcher.engineSecure: true",
		"    launcher.type: process",
	}
	if !slices.Equal(got, want) {
		t.Errorf("output:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
