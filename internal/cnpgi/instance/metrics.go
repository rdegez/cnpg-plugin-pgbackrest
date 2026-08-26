/*
Copyright The CloudNativePG Contributors
Copyright 2025, Opera Norway AS

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package instance

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/cloudnative-pg/cnpg-i/pkg/metrics"
	"github.com/cloudnative-pg/machinery/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pgbackrestv1 "github.com/operasoftware/cnpg-plugin-pgbackrest/api/v1"
	"github.com/operasoftware/cnpg-plugin-pgbackrest/internal/cnpgi/operator/config"
	"github.com/operasoftware/cnpg-plugin-pgbackrest/internal/pgbackrest/catalog"
	pgbackrestCommand "github.com/operasoftware/cnpg-plugin-pgbackrest/internal/pgbackrest/command"
	pgbackrestCredentials "github.com/operasoftware/cnpg-plugin-pgbackrest/internal/pgbackrest/credentials"
	"github.com/operasoftware/cnpg-plugin-pgbackrest/internal/pgbackrest/utils"
)

const (
	firstRecoverabilityPointMetric     = "cnpg_pgbackrest_first_recoverability_point"
	lastAvailableBackupTimestampMetric = "cnpg_pgbackrest_last_available_backup_timestamp"
	lastCollectionTimestampMetric      = "cnpg_pgbackrest_last_collection_timestamp"
	collectionErrorMetric              = "cnpg_pgbackrest_collection_error"
)

const (
	// CacheTTLEnvVar is the name of the environment variable overriding the
	// amount of time a backup catalog read is reused across scrapes.
	CacheTTLEnvVar = "PGBACKREST_METRICS_CACHE_TTL"

	// TimeoutEnvVar is the name of the environment variable overriding the
	// maximum duration of a single backup catalog read.
	TimeoutEnvVar = "PGBACKREST_METRICS_TIMEOUT"

	// DefaultCacheTTL is how long a backup catalog read is reused across
	// scrapes. The metrics exposed here move at most once per backup, while
	// Prometheus scrapes every 15 to 60 seconds, so caching aggressively costs
	// nothing in freshness and saves one "pgbackrest info" (a process fork plus
	// object store round trips) per scrape per instance.
	DefaultCacheTTL = 5 * time.Minute

	// DefaultTimeout bounds a single backup catalog read.
	DefaultTimeout = 20 * time.Second
)

// recoveryWindow is the set of timestamps derived from one backup catalog read.
type recoveryWindow struct {
	firstRecoverabilityPoint int64
	lastAvailableBackup      int64
	collectedAt              time.Time
}

type cacheEntry struct {
	window    recoveryWindow
	expiresAt time.Time
	valid     bool
}

// catalogCache memoizes recovery windows per archive and stanza.
//
// The mutex is deliberately held across the refresh callback: concurrent or
// overlapping scrapes must not each fork their own "pgbackrest info". The
// losers of the race wait and then observe the value the winner just stored.
type catalogCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]*cacheEntry
}

// get returns the cached recovery window for key, refreshing it when stale.
//
// The boolean reports whether a usable window is being returned. When refresh
// fails but a previously collected window is available, that stale window is
// returned along with the error, so callers can keep exposing the last known
// good values while flagging the failure.
func (c *catalogCache) get(
	ctx context.Context,
	key string,
	refresh func(context.Context) (recoveryWindow, error),
) (recoveryWindow, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry := c.entries[key]
	if entry != nil && entry.valid && time.Now().Before(entry.expiresAt) {
		return entry.window, true, nil
	}

	window, err := refresh(ctx)
	if err != nil {
		if entry != nil && entry.valid {
			return entry.window, true, err
		}
		return recoveryWindow{}, false, err
	}

	if entry == nil {
		entry = &cacheEntry{}
		c.entries[key] = entry
	}
	entry.window = window
	entry.valid = true
	entry.expiresAt = time.Now().Add(c.ttl)

	return window, true, nil
}

// MetricsServiceImplementation is the implementation of the Metrics Service
type MetricsServiceImplementation struct {
	metrics.UnimplementedMetricsServer
	Client  client.Client
	cache   *catalogCache
	timeout time.Duration
}

// NewMetricsServiceImplementation builds a Metrics service reading its cache TTL
// and timeout from the environment. Both knobs can be set per cluster through
// the Archive's instanceSidecarConfiguration.env.
func NewMetricsServiceImplementation(ctx context.Context, cli client.Client) *MetricsServiceImplementation {
	return &MetricsServiceImplementation{
		Client:  cli,
		timeout: durationFromEnv(ctx, TimeoutEnvVar, DefaultTimeout),
		cache: &catalogCache{
			ttl:     durationFromEnv(ctx, CacheTTLEnvVar, DefaultCacheTTL),
			entries: make(map[string]*cacheEntry),
		},
	}
}

func durationFromEnv(ctx context.Context, name string, fallback time.Duration) time.Duration {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}

	value, err := time.ParseDuration(raw)
	if err != nil || value <= 0 {
		log.FromContext(ctx).Warning("Ignoring invalid duration, using the default",
			"variable", name, "value", raw, "default", fallback)
		return fallback
	}

	return value
}

// GetCapabilities implements the MetricsServer interface
func (m *MetricsServiceImplementation) GetCapabilities(
	_ context.Context,
	_ *metrics.MetricsCapabilitiesRequest,
) (*metrics.MetricsCapabilitiesResult, error) {
	return &metrics.MetricsCapabilitiesResult{
		Capabilities: []*metrics.MetricsCapability{
			{
				Type: &metrics.MetricsCapability_Rpc{
					Rpc: &metrics.MetricsCapability_RPC{
						Type: metrics.MetricsCapability_RPC_TYPE_METRICS,
					},
				},
			},
		},
	}, nil
}

// Define implements the MetricsServer interface
func (m *MetricsServiceImplementation) Define(
	_ context.Context,
	_ *metrics.DefineMetricsRequest,
) (*metrics.DefineMetricsResult, error) {
	gauge := func(fqName, help string) *metrics.Metric {
		return &metrics.Metric{
			FqName: fqName,
			Help:   help,
			ValueType: &metrics.MetricType{
				Type: metrics.MetricType_TYPE_GAUGE,
			},
		}
	}

	return &metrics.DefineMetricsResult{
		Metrics: []*metrics.Metric{
			gauge(firstRecoverabilityPointMetric,
				"The first point of recoverability for pgBackRest as a unix timestamp, "+
					"0 when the stanza holds no successful backup"),
			gauge(lastAvailableBackupTimestampMetric,
				"The last available backup timestamp for pgBackRest as a unix timestamp, "+
					"0 when the stanza holds no successful backup"),
			gauge(lastCollectionTimestampMetric,
				"Unix timestamp of the last successful read of the pgBackRest backup catalog"),
			gauge(collectionErrorMetric,
				"1 when the last attempt to read the pgBackRest backup catalog failed, 0 otherwise"),
		},
	}, nil
}

// Collect implements the MetricsServer interface.
//
// A failed catalog read is reported through collectionErrorMetric rather than
// by returning an error: CloudNativePG drops every plugin metric of the scrape
// when the Collect RPC fails, which would take the error indicator down with
// the rest. Timestamps are omitted entirely when nothing has ever been
// collected, so that alerts can rely on absent() instead of having to treat a
// spurious 0 (January 1970) as "no backup".
func (m *MetricsServiceImplementation) Collect(
	ctx context.Context,
	request *metrics.CollectMetricsRequest,
) (*metrics.CollectMetricsResult, error) {
	contextLogger := log.FromContext(ctx)

	configuration, err := config.NewFromClusterJSON(request.ClusterDefinition)
	if err != nil {
		return nil, fmt.Errorf("while parsing cluster definition: %w", err)
	}

	if configuration.PgbackrestObjectName == "" {
		contextLogger.Debug("No pgbackrest archive configured, skipping metrics collection")
		return &metrics.CollectMetricsResult{}, nil
	}

	cacheKey := configuration.GetArchiveObjectKey().String() + "/" + configuration.Stanza
	window, haveWindow, err := m.cache.get(ctx, cacheKey, func(ctx context.Context) (recoveryWindow, error) {
		return m.collectRecoveryWindow(ctx, configuration)
	})

	result := &metrics.CollectMetricsResult{}
	collect := func(fqName string, value float64) {
		result.Metrics = append(result.Metrics, &metrics.CollectMetric{FqName: fqName, Value: value})
	}

	if err != nil {
		contextLogger.Error(err, "while reading the pgbackrest backup catalog for metrics",
			"stale", haveWindow)
		collect(collectionErrorMetric, 1)
		if !haveWindow {
			return result, nil
		}
	} else {
		collect(collectionErrorMetric, 0)
	}

	collect(firstRecoverabilityPointMetric, float64(window.firstRecoverabilityPoint))
	collect(lastAvailableBackupTimestampMetric, float64(window.lastAvailableBackup))
	collect(lastCollectionTimestampMetric, float64(window.collectedAt.Unix()))

	return result, nil
}

// collectRecoveryWindow reads the backup catalog and derives the recovery window.
//
// An error is returned only when the catalog could not be read. A stanza that
// exists but holds no successful backup is a legitimate state, reported as a
// zeroed window so that it gets cached like any other result.
func (m *MetricsServiceImplementation) collectRecoveryWindow(
	ctx context.Context,
	configuration *config.PluginConfiguration,
) (recoveryWindow, error) {
	contextLogger := log.FromContext(ctx)

	// CloudNativePG invokes Collect with context.Background(), so the scrape
	// carries no deadline down to us. Impose our own: a slow or unreachable
	// object store must not hang the instance manager's /metrics handler.
	ctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	var archive pgbackrestv1.Archive
	if err := m.Client.Get(ctx, configuration.GetArchiveObjectKey(), &archive); err != nil {
		return recoveryWindow{}, fmt.Errorf("while getting archive object: %w", err)
	}

	env, err := pgbackrestCredentials.EnvSetBackupCloudCredentials(
		ctx,
		m.Client,
		archive.Namespace,
		&archive.Spec.Configuration,
		utils.SanitizedEnviron())
	if err != nil {
		return recoveryWindow{}, fmt.Errorf("while getting credentials: %w", err)
	}

	backupCatalog, err := pgbackrestCommand.GetBackupList(ctx, &archive.Spec.Configuration, configuration.Stanza, env)
	if err != nil {
		return recoveryWindow{}, fmt.Errorf("while getting backup list: %w", err)
	}

	window := recoveryWindow{collectedAt: time.Now()}

	if backupCatalog.StanzaMissing() {
		contextLogger.Debug("Pgbackrest stanza not created yet, reporting an empty recovery window")
		return window, nil
	}

	firstRecoverability, lastBackup, err := getRecoveryWindow(backupCatalog)
	if err != nil {
		contextLogger.Debug("No backup data available for metrics", "reason", err.Error())
		return window, nil
	}

	window.firstRecoverabilityPoint = firstRecoverability
	window.lastAvailableBackup = lastBackup

	return window, nil
}

// getRecoveryWindow extracts first recoverability point and last backup timestamp
// from the backup catalog. Returns unix timestamps.
func getRecoveryWindow(backupCatalog *catalog.Catalog) (firstRecoverability, lastBackup int64, err error) {
	if backupCatalog == nil || len(backupCatalog.Backups) == 0 {
		return 0, 0, errors.New("no backups found")
	}

	firstPoint := backupCatalog.FirstRecoverabilityPoint()
	lastPoint := backupCatalog.GetLastSuccessfulBackupTime()

	if firstPoint == nil || lastPoint == nil {
		return 0, 0, errors.New("no successful backups found")
	}

	return firstPoint.Unix(), lastPoint.Unix(), nil
}
