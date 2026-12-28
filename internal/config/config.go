// Package config defines and validates ZenBPM runtime configuration.
package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/pbinitiative/zenbpm/internal/cluster/network"
	"github.com/pbinitiative/zenbpm/internal/cluster/types"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/extensions"
	"github.com/rqlite/rqlite/v10/cdc"
)

// TODO: add support for discovery modes
const (
	DiscoModeNone     = ""
	DiscoModeConsulKV = "consul-kv"
	DiscoModeEtcdKV   = "etcd-kv"
	DiscoModeDNS      = "dns"
	DiscoModeDNSSRV   = "dns-srv"
)

type Config struct {
	HttpServer HttpServer `yaml:"httpServer" json:"httpServer"` // configuration of the public REST server
	GrpcServer GrpcServer `yaml:"grpcServer" json:"grpcServer"` // configuration of the public GRPC server
	Tracing    Tracing    `yaml:"tracing" json:"tracing"`
	Cluster    Cluster    `yaml:"cluster" json:"cluster"`
	JobManager JobManager `yaml:"jobManager" json:"jobManager"` // defaults and caps for job locks handed to job stream clients
	Jobs       Jobs       `yaml:"jobs" json:"jobs"`             // defaults and caps for the retries of failed jobs
}

// Defaults is a configuration which names nothing: every section whose fields
// carry no env-default gets its defaults here, before the file and the environment are read.
func Defaults() Config {
	return Config{JobManager: DefaultJobManager(), Jobs: DefaultJobs()}
}

// Jobs sets what happens to a job a worker reports as failed without an error
// code: how many attempts it gets and how long it waits between them.
//
// Like JobManager, the fields carry no env-default: DefaultJobs sets them
// before the file and the environment are read, so a value written in either
// is validated as written.
type Jobs struct {
	// DefaultRetries is the number of attempts of a job whose zenbpm:taskDefinition names no retries.
	DefaultRetries int32 `yaml:"defaultRetries" json:"defaultRetries" env:"JOBS_DEFAULT_RETRIES"`
	// MaxRetries caps the retries of a job, whether the definition, a worker or an operator sets them.
	MaxRetries int32 `yaml:"maxRetries" json:"maxRetries" env:"JOBS_MAX_RETRIES"`
	// DefaultRetryBackoff is the backoff of a job whose zenbpm:taskDefinition names none: an
	// ISO-8601 duration or a comma-separated list of them, one per failure, the last repeating.
	DefaultRetryBackoff string `yaml:"defaultRetryBackoff" json:"defaultRetryBackoff" env:"JOBS_DEFAULT_RETRY_BACKOFF"`
	// MaxRetryBackoff caps every backoff a job waits, an ISO-8601 duration.
	MaxRetryBackoff string `yaml:"maxRetryBackoff" json:"maxRetryBackoff" env:"JOBS_MAX_RETRY_BACKOFF"`
}

// DefaultJobs is the jobs section of a configuration which names nothing: the
// limits of an engine which is not configured, taken from the same constants
// as bpmn.DefaultJobRetryLimits, so that a cluster node and an engine embedded
// as a library start alike. That is one attempt, so the first failure without
// an error code creates an incident as it always did, no backoff, at most 100
// retries and a day of backoff.
func DefaultJobs() Jobs {
	return Jobs{
		DefaultRetries: extensions.DefaultJobRetries,
		MaxRetries:     extensions.MaxJobRetries,
		// the engine's default policy is empty, which hands a failed job out
		// again at once and which the configuration says as PT0S
		DefaultRetryBackoff: extensions.FormatBackoffDuration(0),
		MaxRetryBackoff:     extensions.FormatBackoffDuration(extensions.MaxJobRetryBackoff),
	}
}

// WithDefaults returns the section with every field left at its zero value
// replaced by its default. A configuration read by InitConfig has its defaults
// already; one built in code, as an embedding application or a test harness
// builds it, may leave the section out altogether.
func (j Jobs) WithDefaults() Jobs {
	defaults := DefaultJobs()
	if j.DefaultRetries == 0 {
		j.DefaultRetries = defaults.DefaultRetries
	}
	if j.MaxRetries == 0 {
		j.MaxRetries = defaults.MaxRetries
	}
	if strings.TrimSpace(j.DefaultRetryBackoff) == "" {
		j.DefaultRetryBackoff = defaults.DefaultRetryBackoff
	}
	if strings.TrimSpace(j.MaxRetryBackoff) == "" {
		j.MaxRetryBackoff = defaults.MaxRetryBackoff
	}
	return j
}

// Validate rejects a jobs section which does not parse, whose defaults exceed
// their caps, or which would give a job no attempt at all. Every message names
// the field and its environment variable.
func (j Jobs) Validate() error {
	if j.DefaultRetries < 1 {
		return fmt.Errorf("jobs.defaultRetries (JOBS_DEFAULT_RETRIES) must be at least 1, got %d", j.DefaultRetries)
	}
	if j.MaxRetries < 1 {
		return fmt.Errorf("jobs.maxRetries (JOBS_MAX_RETRIES) must be at least 1, got %d", j.MaxRetries)
	}
	if j.DefaultRetries > j.MaxRetries {
		return fmt.Errorf("jobs.defaultRetries (JOBS_DEFAULT_RETRIES) is %d but must not exceed jobs.maxRetries (JOBS_MAX_RETRIES) %d", j.DefaultRetries, j.MaxRetries)
	}
	maxBackoff, err := j.MaxRetryBackoffDuration()
	if err != nil {
		return err
	}
	if maxBackoff <= 0 {
		return fmt.Errorf("jobs.maxRetryBackoff (JOBS_MAX_RETRY_BACKOFF) must be longer than zero, got %q", j.MaxRetryBackoff)
	}
	policy, err := j.DefaultRetryBackoffPolicy()
	if err != nil {
		return err
	}
	for _, backoff := range policy {
		if backoff > maxBackoff {
			return fmt.Errorf("jobs.defaultRetryBackoff (JOBS_DEFAULT_RETRY_BACKOFF) %q has an entry longer than jobs.maxRetryBackoff (JOBS_MAX_RETRY_BACKOFF) %q", j.DefaultRetryBackoff, j.MaxRetryBackoff)
		}
	}
	return nil
}

// DefaultRetryBackoffPolicy parses DefaultRetryBackoff.
func (j Jobs) DefaultRetryBackoffPolicy() ([]time.Duration, error) {
	policy, err := extensions.ParseRetryBackoff(j.DefaultRetryBackoff)
	if err != nil {
		return nil, fmt.Errorf("jobs.defaultRetryBackoff (JOBS_DEFAULT_RETRY_BACKOFF) must be an ISO-8601 duration or a comma-separated list of them such as PT10S,PT1M: %w", err)
	}
	return policy, nil
}

// MaxRetryBackoffDuration parses MaxRetryBackoff.
func (j Jobs) MaxRetryBackoffDuration() (time.Duration, error) {
	backoff, err := extensions.ParseBackoffDuration(j.MaxRetryBackoff)
	if err != nil {
		return 0, fmt.Errorf("jobs.maxRetryBackoff (JOBS_MAX_RETRY_BACKOFF) must be an ISO-8601 duration such as PT24H: %w", err)
	}
	return backoff, nil
}

// JobManager bounds what a job stream client may ask for when it subscribes to a
// job type: how long a delivered job stays locked for it and how many jobs of the
// type it may hold at once. A subscription that sends zero for a value gets the
// default; a subscription that asks for more than the cap gets the cap.
//
// The fields carry no env-default: the defaults are set by DefaultJobManager
// before the file and the environment are read, so that a value left out keeps
// its default while a zero written in the file or the environment stays zero
// and fails validation, as a zero lock would let every lock lapse at once.
type JobManager struct {
	// DefaultLockDurationMs is the lock duration applied to a subscription that does not name one.
	DefaultLockDurationMs int64 `yaml:"defaultLockDurationMs" json:"defaultLockDurationMs" env:"JOB_MANAGER_DEFAULT_LOCK_DURATION_MS"`
	// MaxLockDurationMs caps the lock duration of a subscription and of a lock extension.
	MaxLockDurationMs int64 `yaml:"maxLockDurationMs" json:"maxLockDurationMs" env:"JOB_MANAGER_MAX_LOCK_DURATION_MS"`
	// DefaultMaxActiveJobs is the per-job-type active-job cap applied to a subscription that does not name one.
	DefaultMaxActiveJobs int `yaml:"defaultMaxActiveJobs" json:"defaultMaxActiveJobs" env:"JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS"`
	// MaxActiveJobsCap caps the per-job-type active-job cap a subscription may ask for.
	MaxActiveJobsCap int `yaml:"maxActiveJobsCap" json:"maxActiveJobsCap" env:"JOB_MANAGER_MAX_ACTIVE_JOBS_CAP"`
}

// DefaultJobManager is the job manager section of a configuration which names
// nothing: locks of 30 seconds, at most 24 hours, ten jobs per client and job
// type, at most a thousand.
func DefaultJobManager() JobManager {
	return JobManager{
		DefaultLockDurationMs: 30000,
		MaxLockDurationMs:     86400000,
		DefaultMaxActiveJobs:  10,
		MaxActiveJobsCap:      1000,
	}
}

// MaxLockDurationMillis is the largest lock duration, in milliseconds, the
// engine can represent: a larger configured value would wrap to a negative
// duration and let every lock lapse at once.
const MaxLockDurationMillis = math.MaxInt64 / int64(time.Millisecond)

// MaxActiveJobsCapLimit is the largest active-job cap a subscription can ask
// for: the job stream carries the count as a 32-bit integer.
const MaxActiveJobsCapLimit = math.MaxInt32

// Validate rejects a job manager configuration whose defaults do not fit their
// caps, which would let a lock lapse at once, or which allows more than the
// job stream can carry. Every message names the field and its environment
// variable.
func (j JobManager) Validate() error {
	if j.DefaultLockDurationMs <= 0 {
		return fmt.Errorf("jobManager.defaultLockDurationMs (JOB_MANAGER_DEFAULT_LOCK_DURATION_MS) must be greater than zero, got %d", j.DefaultLockDurationMs)
	}
	if j.MaxLockDurationMs <= 0 {
		return fmt.Errorf("jobManager.maxLockDurationMs (JOB_MANAGER_MAX_LOCK_DURATION_MS) must be greater than zero, got %d", j.MaxLockDurationMs)
	}
	if j.MaxLockDurationMs > MaxLockDurationMillis {
		return fmt.Errorf("jobManager.maxLockDurationMs (JOB_MANAGER_MAX_LOCK_DURATION_MS) is %d but must not exceed %d, the longest duration the engine can represent", j.MaxLockDurationMs, MaxLockDurationMillis)
	}
	if j.DefaultLockDurationMs > j.MaxLockDurationMs {
		return fmt.Errorf("jobManager.defaultLockDurationMs (JOB_MANAGER_DEFAULT_LOCK_DURATION_MS) is %d but must not exceed jobManager.maxLockDurationMs (JOB_MANAGER_MAX_LOCK_DURATION_MS) %d", j.DefaultLockDurationMs, j.MaxLockDurationMs)
	}
	if j.DefaultMaxActiveJobs <= 0 {
		return fmt.Errorf("jobManager.defaultMaxActiveJobs (JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS) must be greater than zero, got %d", j.DefaultMaxActiveJobs)
	}
	if j.MaxActiveJobsCap <= 0 {
		return fmt.Errorf("jobManager.maxActiveJobsCap (JOB_MANAGER_MAX_ACTIVE_JOBS_CAP) must be greater than zero, got %d", j.MaxActiveJobsCap)
	}
	if j.MaxActiveJobsCap > MaxActiveJobsCapLimit {
		return fmt.Errorf("jobManager.maxActiveJobsCap (JOB_MANAGER_MAX_ACTIVE_JOBS_CAP) is %d but must not exceed %d, the largest count a subscription can ask for", j.MaxActiveJobsCap, MaxActiveJobsCapLimit)
	}
	if j.DefaultMaxActiveJobs > j.MaxActiveJobsCap {
		return fmt.Errorf("jobManager.defaultMaxActiveJobs (JOB_MANAGER_DEFAULT_MAX_ACTIVE_JOBS) is %d but must not exceed jobManager.maxActiveJobsCap (JOB_MANAGER_MAX_ACTIVE_JOBS_CAP) %d", j.DefaultMaxActiveJobs, j.MaxActiveJobsCap)
	}
	return nil
}

// TODO: clean up cluster & rqlite configuration
type Cluster struct {
	// BootstrapExpect sets expected number of servers to join into the cluster before bootstrap is called
	NodeId string `yaml:"nodeId" json:"nodeId" env:"CLUSTER_NODE_ID" env-default:"zenbpm"`
	// internal communication bind address
	Addr string `yaml:"addr" json:"addr" env:"CLUSTER_RAFT_ADDR" env-default:"localhost:8090"`
	// inter communication advertise address. If not set, same as internal communication bind address
	Adv         string      `yaml:"adv" json:"adv" env:"CLUSTER_RAFT_ADV" env-default:"localhost:8090"`
	Raft        ClusterRaft `yaml:"raft" json:"raft"`
	CDC         CDC         `yaml:"cdc" json:"cdc"`
	Persistence Persistence `yaml:"persistence" json:"persistence"`
	Script      Script      `yaml:"script" json:"script"`
	Engine      Engine      `yaml:"engine" json:"engine"`
	// PartitionRetryDelay is the initial retry delay for partition lifecycle operations.
	PartitionRetryDelay time.Duration `yaml:"partitionRetryDelay" json:"partitionRetryDelay" env:"CLUSTER_PARTITION_RETRY_DELAY" env-default:"5s"`
	// DesiredPartitions is the number of partitions the cluster forms on
	// bootstrap. It is read when the cluster state is created; changing it on
	// an existing cluster has no effect.
	DesiredPartitions uint32  `yaml:"desiredPartitions" json:"desiredPartitions" env:"CLUSTER_DESIRED_PARTITIONS" env-default:"1"`
	Restore           Restore `yaml:"restore" json:"restore"`
}

// Restore bounds the phases of a cluster restore. Every phase fails with a
// phase-specific error when its deadline passes, so a restore request always
// reaches a terminal response.
type Restore struct {
	// LeaseDuration is how long the restore coordinator's ownership stays valid
	// without a progress update. After a coordinator crash a new restore can be
	// started once the lease expired.
	LeaseDuration time.Duration `yaml:"leaseDuration" json:"leaseDuration" env:"CLUSTER_RESTORE_LEASE_DURATION" env-default:"30s"`
	// BarrierTimeout bounds the wait for every partition leader to stop its
	// engine and fence writes before any partition data is overwritten.
	BarrierTimeout time.Duration `yaml:"barrierTimeout" json:"barrierTimeout" env:"CLUSTER_RESTORE_BARRIER_TIMEOUT" env-default:"1m"`
	// PartitionLoadTimeout bounds streaming one partition image to its leader
	// and copying it into the partition through the raft log.
	PartitionLoadTimeout time.Duration `yaml:"partitionLoadTimeout" json:"partitionLoadTimeout" env:"CLUSTER_RESTORE_PARTITION_LOAD_TIMEOUT" env-default:"30m"`
	// ReconcileTimeout bounds definition sync and pointer rebuild.
	ReconcileTimeout time.Duration `yaml:"reconcileTimeout" json:"reconcileTimeout" env:"CLUSTER_RESTORE_RECONCILE_TIMEOUT" env-default:"10m"`
	// ReadinessTimeout bounds the wait for partition engines to come back after
	// the restore lifted the gate.
	ReadinessTimeout time.Duration `yaml:"readinessTimeout" json:"readinessTimeout" env:"CLUSTER_RESTORE_READINESS_TIMEOUT" env-default:"2m"`
	// StateApplyTimeout bounds a single restore state transition through raft.
	StateApplyTimeout time.Duration `yaml:"stateApplyTimeout" json:"stateApplyTimeout" env:"CLUSTER_RESTORE_STATE_APPLY_TIMEOUT" env-default:"10s"`
	// IngestTimeout bounds receiving and validating the uploaded bundle
	// before the restore takes ownership of the cluster.
	IngestTimeout time.Duration `yaml:"ingestTimeout" json:"ingestTimeout" env:"CLUSTER_RESTORE_INGEST_TIMEOUT" env-default:"1h"`
	// MaxManifestBytes caps the bundle manifest.
	MaxManifestBytes int64 `yaml:"maxManifestBytes" json:"maxManifestBytes" env:"CLUSTER_RESTORE_MAX_MANIFEST_BYTES" env-default:"1048576"`
	// MaxPartitionImageBytes caps one stored (gzipped) partition image, both in
	// the uploaded bundle and on the partition leader receiving it.
	MaxPartitionImageBytes int64 `yaml:"maxPartitionImageBytes" json:"maxPartitionImageBytes" env:"CLUSTER_RESTORE_MAX_PARTITION_IMAGE_BYTES" env-default:"8589934592"`
	// MaxPartitionDatabaseBytes caps one decompressed partition database. The
	// partition leader decompresses the image to disk (see SpoolDir) and
	// copies it into the partition in bounded batches, so this bounds disk
	// usage, not memory.
	MaxPartitionDatabaseBytes int64 `yaml:"maxPartitionDatabaseBytes" json:"maxPartitionDatabaseBytes" env:"CLUSTER_RESTORE_MAX_PARTITION_DATABASE_BYTES" env-default:"17179869184"`
	// MaxPartitionRowBytes caps one row of a partition image, the sum of the
	// byte lengths of its values. The copy into the partition ships rows as
	// bounded statement batches; a row larger than a batch is shipped alone,
	// so the largest row decides the largest batch, raft entry and the memory
	// the copy needs. Checked on the image before the partition is touched.
	MaxPartitionRowBytes int64 `yaml:"maxPartitionRowBytes" json:"maxPartitionRowBytes" env:"CLUSTER_RESTORE_MAX_PARTITION_ROW_BYTES" env-default:"33554432"`
	// SpoolDir is where backups and restores spool partition images: the
	// compressed images of a bundle and, on a partition leader receiving a
	// restore, the decompressed database. It must be disk backed and hold the
	// compressed image plus the decompressed database of the largest
	// partition; a memory-backed location (tmpfs) turns the disk limits above
	// into memory usage. Defaults to the "spool" directory under the node's
	// data directory (cluster.raft.dir).
	SpoolDir string `yaml:"spoolDir" json:"spoolDir" env:"CLUSTER_RESTORE_SPOOL_DIR"`
}

// Engine configures the behaviour of the BPMN engines running on the node partitions.
type Engine struct {
	// ReconciliationScanDisabled disables periodic scans for durable Running tokens.
	// Startup recovery and explicit retry wakeups continue when it is true.
	ReconciliationScanDisabled       bool  `yaml:"reconciliationScanDisabled" json:"reconciliationScanDisabled" env:"CLUSTER_ENGINE_RECONCILIATION_SCAN_DISABLED" env-default:"false"`
	ReconciliationIntervalSeconds    int64 `yaml:"reconciliationIntervalSeconds" json:"reconciliationIntervalSeconds" env:"CLUSTER_ENGINE_RECONCILIATION_INTERVAL_SECONDS" env-default:"60"`
	ReconciliationGracePeriodSeconds int64 `yaml:"reconciliationGracePeriodSeconds" json:"reconciliationGracePeriodSeconds" env:"CLUSTER_ENGINE_RECONCILIATION_GRACE_PERIOD_SECONDS" env-default:"60"`
	ReconciliationBatchSize          int64 `yaml:"reconciliationBatchSize" json:"reconciliationBatchSize" env:"CLUSTER_ENGINE_RECONCILIATION_BATCH_SIZE" env-default:"256"`
	// MaxProcessInstanceNestingDepth is the maximum allowed nesting depth of a process instance in the parent-child chain
	// (call activities, sub processes, multi-instance bodies). When a child process instance exceeds the limit,
	// the engine stops its creation and raises an incident describing a potential infinite loop. Values <= 0 disable the check.
	MaxProcessInstanceNestingDepth int64 `yaml:"maxProcessInstanceNestingDepth" json:"maxProcessInstanceNestingDepth" env:"CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_NESTING_DEPTH" env-default:"100"`
	// MaxProcessInstanceFlowNodeCount is the maximum total number of flow node executions allowed within
	// one process instance. It guards against infinite sequence-flow loops (e.g. an exclusive gateway
	// looping back forever). When the limit is exceeded, the engine fails the token and raises an
	// incident; resolving that incident resets the instance's flow node counter, granting a fresh budget.
	// Values <= 0 disable the check.
	// This constraint is intentionally separate from (and is much larger than) MaxProcessInstanceNestingDepth:
	// legitimate loops may run thousands of iterations while legitimate nesting rarely exceeds double digits.
	MaxProcessInstanceFlowNodeCount int64 `yaml:"maxProcessInstanceFlowNodeCount" json:"maxProcessInstanceFlowNodeCount" env:"CLUSTER_ENGINE_MAX_PROCESS_INSTANCE_FLOW_NODE_COUNT" env-default:"10000"`
	// TestMode allows the calls which exist for tests of processes only: POST /system/v1/timers/advance,
	// which makes the waiting timers due earlier. It must stay off in production.
	TestMode bool `yaml:"testMode" json:"testMode" env:"CLUSTER_ENGINE_TEST_MODE" env-default:"false"`
}

func (e Engine) ValidateReconciliation() error {
	maxSeconds := int64(math.MaxInt64 / int64(time.Second))
	if e.ReconciliationIntervalSeconds <= 0 || e.ReconciliationIntervalSeconds > maxSeconds {
		return fmt.Errorf("cluster.engine.reconciliationIntervalSeconds must be between 1 and %d, got %d", maxSeconds, e.ReconciliationIntervalSeconds)
	}
	if e.ReconciliationGracePeriodSeconds <= 0 || e.ReconciliationGracePeriodSeconds > maxSeconds {
		return fmt.Errorf("cluster.engine.reconciliationGracePeriodSeconds must be between 1 and %d, got %d", maxSeconds, e.ReconciliationGracePeriodSeconds)
	}
	if e.ReconciliationBatchSize <= 0 {
		return fmt.Errorf("cluster.engine.reconciliationBatchSize must be greater than zero, got %d", e.ReconciliationBatchSize)
	}
	return nil
}

// CDC configures the rqlite change data capture output.
type CDC struct {
	Enabled   bool   `yaml:"enabled" json:"enabled" env:"RQLITE_CDC_ENABLED" env-default:"false"`
	Output    string `yaml:"output" json:"output" env:"RQLITE_CDC_OUTPUT"`
	ServiceID string `yaml:"serviceId" json:"serviceId" env:"RQLITE_CDC_SERVICE_ID"`
}

// ResolveServiceID returns the effective base CDC service identifier. A service
// identifier from an advanced rqlite output file takes precedence over the
// identifier configured directly in ZenBPM.
func (c CDC) ResolveServiceID(advancedServiceID string) (string, error) {
	serviceID := advancedServiceID
	if serviceID == "" {
		serviceID = c.ServiceID
	}
	if strings.TrimSpace(serviceID) == "" {
		return "", errors.New("CDC service ID is required when CDC is enabled")
	}
	return serviceID, nil
}

// ValidateDesiredPartitions rejects a partition count the cluster cannot
// form. A cluster with more than one partition never finishes bootstrapping:
// the controller assigns every partition beyond the first to a single node,
// while that node's partition raft group inherits the cluster-wide
// bootstrap-expect and waits for members that are never assigned. Until
// partition membership is implemented the option is limited to one partition rather than accepted silently.
// Lifting the limit also needs the count replicated: every node reads it from
// its own configuration, and telling an absent partition from one still
// forming relies on all nodes agreeing on it (see state.Cluster.PartitionAbsent).
func (c Cluster) ValidateDesiredPartitions() error {
	if c.DesiredPartitions > 1 {
		return fmt.Errorf("cluster.desiredPartitions=%d is not supported yet: partitions beyond the first cannot bootstrap because partition membership is not implemented; use 1", c.DesiredPartitions)
	}
	return nil
}

// ValidateCDC verifies that an enabled CDC output can be constructed.
func (c Cluster) ValidateCDC() error {
	if !c.CDC.Enabled {
		return nil
	}

	cdcOutput := c.CDC.Output
	if cdcOutput == "" {
		return errors.New("CDC output is required when CDC is enabled")
	}

	cdcConfig, err := cdc.NewConfig(cdcOutput)
	if err != nil {
		return fmt.Errorf("failed to load CDC output: %w", err)
	}
	tlsConfig, err := cdcConfig.TLSConfig()
	if err != nil {
		return fmt.Errorf("failed to build CDC output TLS settings: %w", err)
	}
	// NewSink performs the same endpoint check as cdc.NewService. Constructing
	// and closing it does not issue a network request.
	sink, err := cdc.NewSink(cdc.SinkConfig{
		Endpoint:        cdcConfig.Endpoint,
		TLSConfig:       tlsConfig,
		TransmitTimeout: cdcConfig.TransmitTimeout,
	})
	if err != nil {
		return fmt.Errorf("failed to validate CDC output endpoint: %w", err)
	}
	if err := sink.Close(); err != nil {
		return fmt.Errorf("failed to close CDC output sink: %w", err)
	}
	if _, err := c.CDC.ResolveServiceID(cdcConfig.ServiceID); err != nil {
		return err
	}
	return nil
}

// JoinRequestTimeout bounds a single join call to one of the join addresses.
const JoinRequestTimeout = time.Second

// StartupApplyTimeout bounds the wait of a starting node for the raft log it
// holds to be applied. A node restarting with existing raft state applies
// nothing past its snapshot until the cluster has a leader again, so the wait
// covers the time the cluster takes to regain its quorum.
const StartupApplyTimeout = 120 * time.Second

// JoinBudget is the longest an explicit join can take with this
// configuration: every attempt calls each join address in turn, each call
// bounded by JoinRequestTimeout, and attempts are JoinInterval apart.
func (r ClusterRaft) JoinBudget() time.Duration {
	attempts := max(r.JoinAttempts, 0)
	if attempts == 0 {
		return 0
	}
	return time.Duration(attempts*len(r.JoinAddresses))*JoinRequestTimeout + time.Duration(attempts-1)*r.JoinInterval
}

type ClusterRaft struct {
	// Dir is path to node data. Always set
	Dir string `yaml:"dir" json:"dir" env:"CLUSTER_RAFT_DIR" env-default:"zen_bpm_node_data"`
	// Configure as non-voting node
	NonVoter bool `yaml:"nonVoter" json:"nonVoter" env:"CLUSTER_RAFT_NON_VOTER"`
	// Number of join attempts to make
	JoinAttempts int `yaml:"joinAttempts" json:"joinAttempts" env:"CLUSTER_RAFT_JOIN_ATTEMPTS" env-default:"5"`
	// Period between join attempts
	JoinInterval time.Duration `yaml:"joinInterval" json:"joinInterval" env:"CLUSTER_RAFT_JOIN_INTERVAL" env-default:"2s"`
	// List of nodes, in host:port form, through which a cluster can be joined
	JoinAddresses []string `yaml:"joinAddresses" json:"joinAddresses" env:"CLUSTER_RAFT_JOIN_ADDRESSES" env-default:"localhost:8090"`
	// Minimum number of nodes required for a bootstrap
	BootstrapExpect int `yaml:"bootstrapExpect" json:"bootstrapExpect" env:"CLUSTER_RAFT_BOOTSTRAP_EXPECT" env-default:"1"`
	// Maximum time for bootstrap process
	BootstrapExpectTimeout time.Duration `yaml:"bootstrapExpectTimeout" json:"bootstrapExpectTimeout" env:"CLUSTER_RAFT_EXPECT_BOOTSTRAP_TIMEOUT" env-default:"10s"`
	// Bootstrap bool `yaml:"bootstrap" json:"bootstrap" env:"CLUSTER_RAFT_BOOTSTRAP"`
}

type GrpcServer struct {
	Addr string `yaml:"addr" json:"addr" env:"GRPC_API_ADDR" env-default:":9090"`
}

type HttpServer struct {
	Context string `yaml:"context" json:"context" env:"REST_API_CONTEXT" env-default:"/"`
	Addr    string `yaml:"addr" json:"addr" env:"REST_API_ADDR" env-default:":8080"`
	// MaxRequestBodyBytes bounds request buffering for every HTTP endpoint
	// except the streaming cluster restore endpoint.
	MaxRequestBodyBytes int64 `yaml:"maxRequestBodyBytes" json:"maxRequestBodyBytes" env:"REST_API_MAX_REQUEST_BODY_BYTES" env-default:"10485760"`
	// LogMode controls request logging: "errors" (default, status >= 400 only),
	// "all" (every request) or "off" (no request logging).
	LogMode string `yaml:"logMode" json:"logMode" env:"REST_API_LOG_MODE" env-default:"errors"`
	// LogBody enables capturing request and response bodies for logged requests.
	// When true, bodies are included for whatever LogMode logs (e.g. failed
	// requests in "errors" mode). Capturing buffers the whole body of every
	// request/response in memory even when it ends up not being logged, so keep
	// this off on busy servers unless you need body diagnostics.
	LogBody bool `yaml:"logBody" json:"logBody" env:"REST_API_LOG_BODY" env-default:"false"`
}

// Request logging modes for HttpServer.LogMode.
const (
	// LogModeErrors logs failed requests only (status >= 400).
	LogModeErrors = "errors"
	// LogModeAll logs every request.
	LogModeAll = "all"
	// LogModeOff disables request logging entirely.
	LogModeOff = "off"
)

type Tracing struct {
	Enabled         bool     `yaml:"enabled" json:"enabled" env:"TRACING_ENABLED" env-default:"false"`
	Name            string   `yaml:"name" json:"name" env:"TRACING_APP_NAME" env-default:"ZenBPM"` // application identifier
	TransferHeaders []string `yaml:"transferHeaders" json:"transferHeaders" env:"TRACING_TRANSFER_HEADERS"`
	Endpoint        string   `yaml:"endpoint" env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	// SamplerRatio controls the fraction of new traces that get sampled (0.0 - 1.0).
	// Child spans follow the sampling decision of their parent (ParentBased sampler).
	SamplerRatio float64 `yaml:"samplerRatio" json:"samplerRatio" env:"TRACING_SAMPLER_RATIO" env-default:"1.0"`
}

type Persistence struct {
	InstanceHistoryTTL types.TTL `yaml:"instanceHistoryTTL" env:"PERSISTENCE_INSTANCE_HISTORY_TTL"`
	ProcDefCacheTTL    types.TTL `yaml:"procDefCacheTTL" env:"PERSISTENCE_PROC_DEF_CACHE_TTL_SECONDS" env-default:"24h"`
	ProcDefCacheSize   int       `yaml:"procDefCacheSize" env:"PERSISTENCE_PROC_DEF_CACHE_SIZE" env-default:"200"`
	DecDefCacheTTL     types.TTL `yaml:"decDefCacheTTL" env:"PERSISTENCE_DEC_DEF_CACHE_TTL_SECONDS" env-default:"24h"`
	DecDefCacheSize    int       `yaml:"decDefCacheSize" env:"PERSISTENCE_DEC_DEF_CACHE_SIZE" env-default:"200"`
	RqLite             *RqLite   `yaml:"rqlite" json:"rqlite"`
	Migration          Migration `yaml:"migration" json:"migration"`
}

type Migration struct {
	Dir string `yaml:"dir" json:"dir" env:"PERSISTENCE_MIGRATION_DIR" env-default:"internal/sql/migrations"`
}

type Script struct {
	Feel ScriptVmPoolConf `yaml:"feel" json:"feel"`
	Js   ScriptVmPoolConf `yaml:"js" json:"js"`
}

type ScriptVmPoolConf struct {
	MaxVmPoolSize int `yaml:"maxVmPoolSize" json:"maxVmPoolSize" env-default:"10"`
	MinVmPoolSize int `yaml:"minVmPoolSize" json:"minVmPoolSize"  env-default:"2"`
}

// validate checks the configuration for internal consistency, and activates
// important zenbpm policies. It must be called at least once on a Config
// object before the Config object is used.
func (c *Config) validate() error {
	switch c.HttpServer.LogMode {
	case "", LogModeErrors, LogModeAll, LogModeOff:
	default:
		return fmt.Errorf("invalid httpServer.logMode %q, supported: %s, %s, %s",
			c.HttpServer.LogMode, LogModeErrors, LogModeAll, LogModeOff)
	}
	if c.HttpServer.MaxRequestBodyBytes <= 0 {
		return fmt.Errorf("httpServer.maxRequestBodyBytes must be greater than zero, got %d", c.HttpServer.MaxRequestBodyBytes)
	}
	if err := c.Cluster.ValidateCDC(); err != nil {
		return err
	}
	if err := c.Cluster.ValidateDesiredPartitions(); err != nil {
		return err
	}
	if err := c.JobManager.Validate(); err != nil {
		return err
	}
	if err := c.Cluster.Engine.ValidateReconciliation(); err != nil {
		return err
	}
	if err := c.Jobs.Validate(); err != nil {
		return err
	}
	if c.Cluster.NodeId == "" {
		c.Cluster.NodeId = c.Cluster.Adv
	}
	if c.Cluster.Raft.Dir == "" {
		c.Cluster.Raft.Dir = c.Cluster.NodeId
	}
	dataPath, err := filepath.Abs(c.Cluster.Raft.Dir)
	if err != nil {
		return fmt.Errorf("failed to determine absolute data path: %s", err.Error())
	}
	c.Cluster.Raft.Dir = dataPath

	err = CheckFilePaths(&c.Cluster.Raft)
	if err != nil {
		return err
	}
	if c.Cluster.Restore.SpoolDir == "" {
		c.Cluster.Restore.SpoolDir = filepath.Join(dataPath, "spool")
	} else if c.Cluster.Restore.SpoolDir, err = filepath.Abs(c.Cluster.Restore.SpoolDir); err != nil {
		return fmt.Errorf("failed to determine absolute restore spool path: %s", err.Error())
	}

	if c.Cluster.Adv == "" {
		c.Cluster.Adv = c.Cluster.Addr
	}

	if _, rp, err := net.SplitHostPort(c.Cluster.Addr); err != nil {
		return errors.New("raft bind address not valid")
	} else if _, err := strconv.Atoi(rp); err != nil {
		return errors.New("raft bind port not valid")
	}

	radv, rp, err := net.SplitHostPort(c.Cluster.Adv)
	if err != nil {
		return errors.New("raft advertised address not valid")
	}
	if addr := net.ParseIP(radv); addr != nil && addr.IsUnspecified() {
		return fmt.Errorf("advertised Raft address is not routable (%s), specify it via cluster.raft.addr or cluster.raft.adv",
			radv)
	}
	if _, err := strconv.Atoi(rp); err != nil {
		return errors.New("raft advertised port is not valid")
	}

	// Enforce bootstrapping policies
	if c.Cluster.Raft.BootstrapExpect > 0 && c.Cluster.Raft.NonVoter {
		return errors.New("bootstrapping only applicable to voting nodes")
	}

	// Join parameters OK?
	if len(c.Cluster.Raft.JoinAddresses) > 0 {
		for _, addr := range c.Cluster.Raft.JoinAddresses {
			if _, _, err := net.SplitHostPort(addr); err != nil {
				return fmt.Errorf("%s is an invalid join address", addr)
			}

			if c.Cluster.Raft.BootstrapExpect == 0 {
				if addr == c.Cluster.Adv || addr == c.Cluster.Addr {
					return errors.New("node cannot join with itself unless bootstrapping")
				}
			}
		}
	}
	err = network.CheckJoinAddrs(c.Cluster.Raft.JoinAddresses)
	if err != nil {
		return fmt.Errorf("invalid join addresses: %w", err)
	}

	return nil
}

func InitConfig() Config {
	c := Defaults()
	var fileName string
	confFile := os.Getenv("CONFIG_FILE")
	if confFile == "" {
		wd, err := os.Getwd()
		if err != nil {
			panic(err)
		}
		fileName = filepath.Join(wd, "conf.yaml")
	} else {
		fileName = confFile
	}
	var err error
	if _, perr := os.Stat(fileName); errors.Is(perr, os.ErrNotExist) {
		err = cleanenv.ReadEnv(&c)
		fmt.Printf("Configuration file %s not found. Reading config from ENV.\n", fileName)
	} else {
		err = cleanenv.ReadConfig(fileName, &c)
	}
	if err != nil {
		fmt.Printf("Error occurred while reading the configuration: %s\n", err)
		panic(err)
	}
	err = c.validate()
	if err != nil {
		fmt.Printf("Error occurred while validating configuration: %s\n", err)
		panic(err)
	}
	return c
}
