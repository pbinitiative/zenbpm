package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
)

func TestClusterPartitionRetryDelayFromEnv(t *testing.T) {
	t.Setenv("CLUSTER_PARTITION_RETRY_DELAY", "250ms")

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.PartitionRetryDelay != 250*time.Millisecond {
		t.Errorf("expected PartitionRetryDelay 250ms, got %s", c.Cluster.PartitionRetryDelay)
	}
}

func TestClusterPartitionRetryDelayDefault(t *testing.T) {
	value, wasSet := os.LookupEnv("CLUSTER_PARTITION_RETRY_DELAY")
	t.Cleanup(func() {
		if wasSet {
			if err := os.Setenv("CLUSTER_PARTITION_RETRY_DELAY", value); err != nil {
				t.Errorf("failed to restore CLUSTER_PARTITION_RETRY_DELAY: %v", err)
			}
			return
		}
		if err := os.Unsetenv("CLUSTER_PARTITION_RETRY_DELAY"); err != nil {
			t.Errorf("failed to unset CLUSTER_PARTITION_RETRY_DELAY during cleanup: %v", err)
		}
	})
	if err := os.Unsetenv("CLUSTER_PARTITION_RETRY_DELAY"); err != nil {
		t.Fatalf("failed to unset CLUSTER_PARTITION_RETRY_DELAY: %v", err)
	}

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.PartitionRetryDelay != 5*time.Second {
		t.Errorf("expected default PartitionRetryDelay 5s, got %s", c.Cluster.PartitionRetryDelay)
	}
}

func TestRestoreLimitsDefaults(t *testing.T) {
	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.Restore.MaxPartitionRowBytes != 32<<20 {
		t.Errorf("expected default MaxPartitionRowBytes 33554432, got %d", c.Cluster.Restore.MaxPartitionRowBytes)
	}
	if c.Cluster.Restore.SpoolDir != "" {
		t.Errorf("expected SpoolDir to be resolved by validation, got %q", c.Cluster.Restore.SpoolDir)
	}
}

func TestRestoreSpoolDirDefaultsUnderTheDataDir(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("CLUSTER_RAFT_DIR", dataDir)

	// the whole configuration is validated, so the sections without env-defaults start from their defaults
	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if err := c.validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if want := filepath.Join(dataDir, "spool"); c.Cluster.Restore.SpoolDir != want {
		t.Errorf("expected SpoolDir %q, got %q", want, c.Cluster.Restore.SpoolDir)
	}
}

func TestRestoreSpoolDirFromEnvIsMadeAbsolute(t *testing.T) {
	t.Setenv("CLUSTER_RAFT_DIR", t.TempDir())
	t.Setenv("CLUSTER_RESTORE_SPOOL_DIR", "restore-scratch")

	// the whole configuration is validated, so the sections without env-defaults start from their defaults
	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if err := c.validate(); err != nil {
		t.Fatalf("unexpected validation error: %v", err)
	}
	if !filepath.IsAbs(c.Cluster.Restore.SpoolDir) || filepath.Base(c.Cluster.Restore.SpoolDir) != "restore-scratch" {
		t.Errorf("expected an absolute path ending in restore-scratch, got %q", c.Cluster.Restore.SpoolDir)
	}
}

func TestHttpServerLogModeFromEnv(t *testing.T) {
	t.Setenv("REST_API_LOG_MODE", "all")

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.HttpServer.LogMode != LogModeAll {
		t.Errorf("expected LogMode %q, got %q", LogModeAll, c.HttpServer.LogMode)
	}
}

func TestHttpServerLogModeValidation(t *testing.T) {
	c := Config{}
	c.HttpServer.LogMode = "verbose"
	if err := c.validate(); err == nil {
		t.Error("expected validation error for unsupported log mode")
	}
}

func TestHttpServerLogModeDefault(t *testing.T) {
	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.HttpServer.LogMode != LogModeErrors {
		t.Errorf("expected default LogMode %q, got %q", LogModeErrors, c.HttpServer.LogMode)
	}
}

func TestHttpServerMaxRequestBodyBytesFromEnv(t *testing.T) {
	t.Setenv("REST_API_MAX_REQUEST_BODY_BYTES", "2048")

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.HttpServer.MaxRequestBodyBytes != 2048 {
		t.Errorf("expected MaxRequestBodyBytes 2048, got %d", c.HttpServer.MaxRequestBodyBytes)
	}
}

func TestHttpServerMaxRequestBodyBytesDefault(t *testing.T) {
	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.HttpServer.MaxRequestBodyBytes != 10*1024*1024 {
		t.Errorf("expected MaxRequestBodyBytes 10485760, got %d", c.HttpServer.MaxRequestBodyBytes)
	}
}

func TestHttpServerMaxRequestBodyBytesValidation(t *testing.T) {
	c := Config{}
	c.HttpServer.LogMode = LogModeErrors

	err := c.validate()
	if err == nil {
		t.Fatal("expected validation error for non-positive request body limit")
	}
	if !strings.Contains(err.Error(), "httpServer.maxRequestBodyBytes must be greater than zero") {
		t.Errorf("expected request body limit validation error, got: %v", err)
	}
}

func TestEngineTestModeIsOffUnlessItIsSet(t *testing.T) {
	const variable = "CLUSTER_ENGINE_TEST_MODE"
	t.Setenv(variable, "") // restores the variable after the test
	if err := os.Unsetenv(variable); err != nil {
		t.Fatalf("failed to unset %s: %v", variable, err)
	}
	configFile := t.TempDir() + "/config.yaml"
	for content, expected := range map[string]bool{
		"cluster:\n  engine: {}\n":                  false,
		"cluster:\n  engine:\n    testMode: true\n": true,
	} {
		if err := os.WriteFile(configFile, []byte(content), 0o600); err != nil {
			t.Fatalf("failed to write config file: %v", err)
		}
		var c Config
		if err := cleanenv.ReadConfig(configFile, &c); err != nil {
			t.Fatalf("failed to read YAML config: %v", err)
		}
		if c.Cluster.Engine.TestMode != expected {
			t.Errorf("expected TestMode %t of %q, got %t", expected, content, c.Cluster.Engine.TestMode)
		}
	}

	t.Setenv(variable, "true")
	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if !c.Cluster.Engine.TestMode {
		t.Errorf("expected TestMode to be set by %s", variable)
	}
}

func TestEngineMaxProcessInstanceNestingDepthDefault(t *testing.T) {
	unsetEngineMaxProcessInstanceNestingDepthEnv(t)

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceNestingDepth != 100 {
		t.Errorf("expected default MaxProcessInstanceNestingDepth 100, got %d", c.Cluster.Engine.MaxProcessInstanceNestingDepth)
	}
}

func TestEngineMaxProcessInstanceNestingDepthFromEnv(t *testing.T) {
	t.Setenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH", "37")

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceNestingDepth != 37 {
		t.Errorf("expected MaxProcessInstanceNestingDepth 37, got %d", c.Cluster.Engine.MaxProcessInstanceNestingDepth)
	}
}

func TestEngineMaxProcessInstanceNestingDepthFromYAML(t *testing.T) {
	unsetEngineMaxProcessInstanceNestingDepthEnv(t)
	configFile := t.TempDir() + "/config.yaml"
	if err := os.WriteFile(configFile, []byte("cluster:\n  engine:\n    maxProcessInstanceNestingDepth: 42\n"), 0o600); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	var c Config
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceNestingDepth != 42 {
		t.Errorf("expected MaxProcessInstanceNestingDepth 42, got %d", c.Cluster.Engine.MaxProcessInstanceNestingDepth)
	}
}

func TestEngineMaxProcessInstanceFlowNodeCountDefault(t *testing.T) {
	unsetEngineMaxProcessInstanceFlowNodeCountEnv(t)

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceFlowNodeCount != 10000 {
		t.Errorf("expected default MaxProcessInstanceFlowNodeCount 10000, got %d", c.Cluster.Engine.MaxProcessInstanceFlowNodeCount)
	}
}

func TestEngineMaxProcessInstanceFlowNodeCountFromEnv(t *testing.T) {
	t.Setenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT", "321")

	var c Config
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceFlowNodeCount != 321 {
		t.Errorf("expected MaxProcessInstanceFlowNodeCount 321, got %d", c.Cluster.Engine.MaxProcessInstanceFlowNodeCount)
	}
}

func TestEngineMaxProcessInstanceFlowNodeCountFromYAML(t *testing.T) {
	unsetEngineMaxProcessInstanceFlowNodeCountEnv(t)
	configFile := t.TempDir() + "/config.yaml"
	if err := os.WriteFile(configFile, []byte("cluster:\n  engine:\n    maxProcessInstanceFlowNodeCount: -1\n"), 0o600); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	var c Config
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}
	if c.Cluster.Engine.MaxProcessInstanceFlowNodeCount != -1 {
		t.Errorf("expected MaxProcessInstanceFlowNodeCount -1, got %d", c.Cluster.Engine.MaxProcessInstanceFlowNodeCount)
	}
}

func unsetEngineMaxProcessInstanceNestingDepthEnv(t *testing.T) {
	t.Helper()
	value, wasSet := os.LookupEnv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH")
	t.Cleanup(func() {
		if wasSet {
			if err := os.Setenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH", value); err != nil {
				t.Errorf("failed to restore CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH: %v", err)
			}
			return
		}
		if err := os.Unsetenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH"); err != nil {
			t.Errorf("failed to unset CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH during cleanup: %v", err)
		}
	})
	if err := os.Unsetenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH"); err != nil {
		t.Fatalf("failed to unset CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH: %v", err)
	}
}

func unsetEngineMaxProcessInstanceFlowNodeCountEnv(t *testing.T) {
	t.Helper()
	value, wasSet := os.LookupEnv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT")
	t.Cleanup(func() {
		if wasSet {
			if err := os.Setenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT", value); err != nil {
				t.Errorf("failed to restore CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT: %v", err)
			}
			return
		}
		if err := os.Unsetenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT"); err != nil {
			t.Errorf("failed to unset CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT during cleanup: %v", err)
		}
	})
	if err := os.Unsetenv("CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT"); err != nil {
		t.Fatalf("failed to unset CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT: %v", err)
	}
}

func TestClusterDesiredPartitionsValidation(t *testing.T) {
	for _, desired := range []uint32{0, 1} {
		if err := (Cluster{DesiredPartitions: desired}).ValidateDesiredPartitions(); err != nil {
			t.Errorf("desiredPartitions=%d must be accepted, got %v", desired, err)
		}
	}
	err := Cluster{DesiredPartitions: 2}.ValidateDesiredPartitions()
	if err == nil {
		t.Fatal("expected validation error: a second partition can never finish bootstrapping")
	}
	if !strings.Contains(err.Error(), "desiredPartitions=2") {
		t.Errorf("error should name the offending value, got %q", err.Error())
	}
}

func TestJobManagerDefaults(t *testing.T) {
	for _, env := range []string{"JOB_MANAGER_DEFAULT_LOCK_DURATION_MS", "JOB_MANAGER_MAX_LOCK_DURATION_MS", "JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS", "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"} {
		t.Setenv(env, "")
		if err := os.Unsetenv(env); err != nil {
			t.Fatalf("failed to unset %s: %v", env, err)
		}
	}

	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	expected := JobManager{DefaultLockDurationMs: 30000, MaxLockDurationMs: 86400000, DefaultMaxActiveJobs: 10, MaxActiveJobsCap: 1000}
	if c.JobManager != expected {
		t.Errorf("expected job manager defaults %+v, got %+v", expected, c.JobManager)
	}
	if err := c.JobManager.Validate(); err != nil {
		t.Errorf("the defaults must validate, got %v", err)
	}
}

// TestJobManagerOmittedInYAMLKeepsTheDefaults reads a file without a job
// manager section the way InitConfig does.
func TestJobManagerOmittedInYAMLKeepsTheDefaults(t *testing.T) {
	unsetJobManagerEnv(t)
	configFile := writeConfigFile(t, "httpServer:\n  addr: :8080\n")

	c := Defaults()
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}
	if c.JobManager != DefaultJobManager() {
		t.Errorf("expected the defaults %+v, got %+v", DefaultJobManager(), c.JobManager)
	}
}

func TestJobManagerFromEnv(t *testing.T) {
	t.Setenv("JOB_MANAGER_DEFAULT_LOCK_DURATION_MS", "5000")
	t.Setenv("JOB_MANAGER_MAX_LOCK_DURATION_MS", "60000")
	t.Setenv("JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS", "4")
	t.Setenv("JOB_MANAGER_MAX_ACTIVE_JOBS_CAP", "40")

	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	expected := JobManager{DefaultLockDurationMs: 5000, MaxLockDurationMs: 60000, DefaultMaxActiveJobs: 4, MaxActiveJobsCap: 40}
	if c.JobManager != expected {
		t.Errorf("expected job manager settings %+v, got %+v", expected, c.JobManager)
	}
}

func TestJobManagerFromYAML(t *testing.T) {
	unsetJobManagerEnv(t)
	configFile := writeConfigFile(t, "jobManager:\n  defaultLockDurationMs: 7000\n  maxLockDurationMs: 70000\n  defaultMaxActiveJobs: 7\n  maxActiveJobsCap: 70\n")

	c := Defaults()
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}
	expected := JobManager{DefaultLockDurationMs: 7000, MaxLockDurationMs: 70000, DefaultMaxActiveJobs: 7, MaxActiveJobsCap: 70}
	if c.JobManager != expected {
		t.Errorf("expected job manager settings %+v, got %+v", expected, c.JobManager)
	}
}

// TestJobManagerZeroInYAMLIsAViolation shows a zero written in the file is
// not taken for an omitted value: it stays zero and validation names it.
func TestJobManagerZeroInYAMLIsAViolation(t *testing.T) {
	unsetJobManagerEnv(t)
	tests := []struct {
		name     string
		content  string
		expected string
	}{
		{"zero default lock duration", "jobManager:\n  defaultLockDurationMs: 0\n", "jobManager.defaultLockDurationMs"},
		{"zero max lock duration", "jobManager:\n  maxLockDurationMs: 0\n", "jobManager.maxLockDurationMs"},
		{"zero default active jobs", "jobManager:\n  defaultMaxActiveJobs: 0\n", "jobManager.defaultMaxActiveJobs"},
		{"zero active jobs cap", "jobManager:\n  maxActiveJobsCap: 0\n", "jobManager.maxActiveJobsCap"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			configFile := writeConfigFile(t, tt.content)

			c := Defaults()
			if err := cleanenv.ReadConfig(configFile, &c); err != nil {
				t.Fatalf("failed to read YAML config: %v", err)
			}

			err := c.JobManager.Validate()
			if err == nil {
				t.Fatalf("expected a zero in the file to be a violation, got %+v", c.JobManager)
			}
			if !strings.Contains(err.Error(), tt.expected) {
				t.Errorf("expected the message to name %s, got %q", tt.expected, err)
			}
		})
	}
}

func TestJobManagerZeroInEnvIsAViolation(t *testing.T) {
	unsetJobManagerEnv(t)
	t.Setenv("JOB_MANAGER_MAX_ACTIVE_JOBS_CAP", "0")

	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}

	err := c.JobManager.Validate()
	if err == nil || !strings.Contains(err.Error(), "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP") {
		t.Errorf("expected a zero in the environment to be a violation naming the variable, got %v", err)
	}
}

// TestJobManagerEnvOverridesTheFile shows the environment still wins over the
// file, a zero in the file included.
func TestJobManagerEnvOverridesTheFile(t *testing.T) {
	unsetJobManagerEnv(t)
	t.Setenv("JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS", "4")
	configFile := writeConfigFile(t, "jobManager:\n  defaultMaxActiveJobs: 0\n  maxActiveJobsCap: 70\n")

	c := Defaults()
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}

	expected := JobManager{DefaultLockDurationMs: 30000, MaxLockDurationMs: 86400000, DefaultMaxActiveJobs: 4, MaxActiveJobsCap: 70}
	if c.JobManager != expected {
		t.Errorf("expected %+v, got %+v", expected, c.JobManager)
	}
	if err := c.JobManager.Validate(); err != nil {
		t.Errorf("the overridden configuration must validate, got %v", err)
	}
}

func TestJobsDefaultsGiveOneAttemptWithoutBackoff(t *testing.T) {
	unsetJobsEnv(t)

	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	expected := Jobs{DefaultRetries: 1, MaxRetries: 100, DefaultRetryBackoff: "PT0S", MaxRetryBackoff: "PT24H"}
	if c.Jobs != expected {
		t.Errorf("expected jobs defaults %+v, got %+v", expected, c.Jobs)
	}
	if err := c.Jobs.Validate(); err != nil {
		t.Errorf("the defaults must validate, got %v", err)
	}
}

// TestJobsDefaultsAreThoseOfAnEngineWhichIsNotConfigured shows a cluster node
// and an engine embedded as a library start with the same retry limits.
func TestJobsDefaultsAreThoseOfAnEngineWhichIsNotConfigured(t *testing.T) {
	engine := bpmn.DefaultJobRetryLimits()
	jobs := DefaultJobs()

	maxBackoff, err := jobs.MaxRetryBackoffDuration()
	if err != nil {
		t.Fatalf("the default backoff cap must parse, got %v", err)
	}
	policy, err := jobs.DefaultRetryBackoffPolicy()
	if err != nil {
		t.Fatalf("the default backoff must parse, got %v", err)
	}
	if jobs.DefaultRetries != engine.DefaultRetries || jobs.MaxRetries != engine.MaxRetries || maxBackoff != engine.MaxRetryBackoff {
		t.Errorf("expected the engine's limits %+v, got %+v", engine, jobs)
	}
	if len(engine.DefaultRetryBackoff) == 0 && (len(policy) != 1 || policy[0] != 0) {
		t.Errorf("expected no backoff like the engine, got %v", policy)
	}
}

func TestJobsFromEnv(t *testing.T) {
	t.Setenv("JOBS_DEFAULT_RETRIES", "3")
	t.Setenv("JOBS_MAX_RETRIES", "10")
	t.Setenv("JOBS_DEFAULT_RETRY_BACKOFF", "PT10S,PT1M")
	t.Setenv("JOBS_MAX_RETRY_BACKOFF", "PT1H")

	c := Defaults()
	if err := cleanenv.ReadEnv(&c); err != nil {
		t.Fatalf("failed to read config from env: %v", err)
	}
	expected := Jobs{DefaultRetries: 3, MaxRetries: 10, DefaultRetryBackoff: "PT10S,PT1M", MaxRetryBackoff: "PT1H"}
	if c.Jobs != expected {
		t.Errorf("expected jobs settings %+v, got %+v", expected, c.Jobs)
	}
	policy, err := c.Jobs.DefaultRetryBackoffPolicy()
	if err != nil {
		t.Fatalf("failed to parse the default policy: %v", err)
	}
	if len(policy) != 2 || policy[0] != 10*time.Second || policy[1] != time.Minute {
		t.Errorf("expected the policy [10s 1m], got %v", policy)
	}
}

func TestJobsFromYAML(t *testing.T) {
	unsetJobsEnv(t)
	configFile := writeConfigFile(t, "jobs:\n  defaultRetries: 3\n  maxRetries: 5\n  defaultRetryBackoff: PT5S\n  maxRetryBackoff: PT10M\n")

	c := Defaults()
	if err := cleanenv.ReadConfig(configFile, &c); err != nil {
		t.Fatalf("failed to read YAML config: %v", err)
	}
	expected := Jobs{DefaultRetries: 3, MaxRetries: 5, DefaultRetryBackoff: "PT5S", MaxRetryBackoff: "PT10M"}
	if c.Jobs != expected {
		t.Errorf("expected jobs settings %+v, got %+v", expected, c.Jobs)
	}
}

func TestJobsValidationNamesFieldAndEnvVariable(t *testing.T) {
	tests := []struct {
		name     string
		mutate   func(*Jobs)
		expected []string
	}{
		{"no default attempt", func(j *Jobs) { j.DefaultRetries = 0 }, []string{"jobs.defaultRetries", "JOBS_DEFAULT_RETRIES"}},
		{"no retries allowed", func(j *Jobs) { j.MaxRetries = 0 }, []string{"jobs.maxRetries", "JOBS_MAX_RETRIES"}},
		{"default above the cap", func(j *Jobs) { j.DefaultRetries = 101 }, []string{"jobs.defaultRetries", "jobs.maxRetries"}},
		{"unparsable default backoff", func(j *Jobs) { j.DefaultRetryBackoff = "10s" }, []string{"jobs.defaultRetryBackoff", "JOBS_DEFAULT_RETRY_BACKOFF"}},
		{"default backoff in months", func(j *Jobs) { j.DefaultRetryBackoff = "P1M" }, []string{"jobs.defaultRetryBackoff", "months"}},
		{"unparsable backoff cap", func(j *Jobs) { j.MaxRetryBackoff = "" }, []string{"jobs.maxRetryBackoff", "JOBS_MAX_RETRY_BACKOFF"}},
		{"zero backoff cap", func(j *Jobs) { j.MaxRetryBackoff = "PT0S" }, []string{"jobs.maxRetryBackoff", "longer than zero"}},
		{"default backoff above the cap", func(j *Jobs) { j.DefaultRetryBackoff = "PT1S,PT48H" }, []string{"jobs.defaultRetryBackoff", "jobs.maxRetryBackoff"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			jobs := DefaultJobs()
			tt.mutate(&jobs)
			err := jobs.Validate()
			if err == nil {
				t.Fatalf("expected a violation for %+v", jobs)
			}
			for _, expected := range tt.expected {
				if !strings.Contains(err.Error(), expected) {
					t.Errorf("expected the message to name %s, got %q", expected, err)
				}
			}
		})
	}
}

func unsetJobManagerEnv(t *testing.T) {
	t.Helper()
	for _, env := range []string{"JOB_MANAGER_DEFAULT_LOCK_DURATION_MS", "JOB_MANAGER_MAX_LOCK_DURATION_MS", "JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS", "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"} {
		t.Setenv(env, "")
		if err := os.Unsetenv(env); err != nil {
			t.Fatalf("failed to unset %s: %v", env, err)
		}
	}
}

func writeConfigFile(t *testing.T, content string) string {
	t.Helper()
	configFile := t.TempDir() + "/config.yaml"
	if err := os.WriteFile(configFile, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}
	return configFile
}

func TestJobManagerValidationNamesFieldAndEnvVariable(t *testing.T) {
	valid := JobManager{DefaultLockDurationMs: 30000, MaxLockDurationMs: 86400000, DefaultMaxActiveJobs: 10, MaxActiveJobsCap: 1000}
	tests := []struct {
		name     string
		mutate   func(*JobManager)
		expected []string
	}{
		{"zero default lock duration", func(j *JobManager) { j.DefaultLockDurationMs = 0 }, []string{"jobManager.defaultLockDurationMs", "JOB_MANAGER_DEFAULT_LOCK_DURATION_MS"}},
		{"negative max lock duration", func(j *JobManager) { j.MaxLockDurationMs = -1 }, []string{"jobManager.maxLockDurationMs", "JOB_MANAGER_MAX_LOCK_DURATION_MS"}},
		{"default lock duration above its cap", func(j *JobManager) { j.DefaultLockDurationMs = j.MaxLockDurationMs + 1 }, []string{"jobManager.defaultLockDurationMs", "JOB_MANAGER_MAX_LOCK_DURATION_MS"}},
		{"zero default active jobs", func(j *JobManager) { j.DefaultMaxActiveJobs = 0 }, []string{"jobManager.defaultMaxActiveJobs", "JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS"}},
		{"zero active jobs cap", func(j *JobManager) { j.MaxActiveJobsCap = 0 }, []string{"jobManager.maxActiveJobsCap", "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"}},
		{"default active jobs above its cap", func(j *JobManager) { j.DefaultMaxActiveJobs = j.MaxActiveJobsCap + 1 }, []string{"jobManager.defaultMaxActiveJobs", "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"}},
		{"max lock duration the engine cannot represent", func(j *JobManager) { j.MaxLockDurationMs = MaxLockDurationMillis + 1 }, []string{"jobManager.maxLockDurationMs", "JOB_MANAGER_MAX_LOCK_DURATION_MS"}},
		{"max lock duration at the int64 limit", func(j *JobManager) { j.MaxLockDurationMs = math.MaxInt64 }, []string{"jobManager.maxLockDurationMs", "JOB_MANAGER_MAX_LOCK_DURATION_MS"}},
		{"active jobs cap above what the job stream carries", func(j *JobManager) { j.MaxActiveJobsCap = MaxActiveJobsCapLimit + 1 }, []string{"jobManager.maxActiveJobsCap", "JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := valid
			tt.mutate(&conf)
			err := conf.Validate()
			if err == nil {
				t.Fatal("expected a validation error")
			}
			for _, expected := range tt.expected {
				if !strings.Contains(err.Error(), expected) {
					t.Errorf("error %q should name %q", err.Error(), expected)
				}
			}
		})
	}
	if err := valid.Validate(); err != nil {
		t.Errorf("the valid configuration must pass, got %v", err)
	}
	largest := valid
	largest.MaxLockDurationMs = MaxLockDurationMillis
	largest.MaxActiveJobsCap = MaxActiveJobsCapLimit
	if err := largest.Validate(); err != nil {
		t.Errorf("the largest representable caps must pass, got %v", err)
	}
}

func unsetJobsEnv(t *testing.T) {
	t.Helper()
	for _, env := range []string{"JOBS_DEFAULT_RETRIES", "JOBS_MAX_RETRIES", "JOBS_DEFAULT_RETRY_BACKOFF", "JOBS_MAX_RETRY_BACKOFF"} {
		t.Setenv(env, "")
		if err := os.Unsetenv(env); err != nil {
			t.Fatalf("failed to unset %s: %v", env, err)
		}
	}
}

func TestClusterRaftJoinBudget(t *testing.T) {
	tests := []struct {
		name string
		raft ClusterRaft
		want time.Duration
	}{
		{name: "no attempts", raft: ClusterRaft{JoinAddresses: []string{"a"}}, want: 0},
		{name: "negative attempts", raft: ClusterRaft{JoinAttempts: -1, JoinInterval: time.Second, JoinAddresses: []string{"a"}}, want: 0},
		{name: "a single attempt waits no interval", raft: ClusterRaft{JoinAttempts: 1, JoinInterval: time.Hour, JoinAddresses: []string{"a"}}, want: JoinRequestTimeout},
		{name: "every attempt calls each address", raft: ClusterRaft{JoinAttempts: 3, JoinInterval: 5 * time.Second, JoinAddresses: []string{"a", "b"}}, want: 3*2*JoinRequestTimeout + 2*5*time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.raft.JoinBudget(); got != tt.want {
				t.Errorf("JoinBudget() = %s, want %s", got, tt.want)
			}
		})
	}
}
