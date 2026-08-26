# Observability

The plugin exposes backup health metrics through the **native Prometheus
exporter of the CloudNativePG instance manager**, using the CNPG-I `Metrics`
service. There is no extra endpoint and no extra scrape target: the metrics show
up on the existing `:9187/metrics` endpoint of every PostgreSQL pod, next to the
in-core `cnpg_*` metrics. If you already scrape your clusters — for example with
`spec.monitoring.enablePodMonitor: true` — these metrics are collected with no
configuration change.

## Metrics

| Metric | Type | Meaning |
| --- | --- | --- |
| `cnpg_pgbackrest_first_recoverability_point` | gauge | UNIX timestamp of the earliest point in time the cluster can be recovered to. `0` when the stanza holds no successful backup. |
| `cnpg_pgbackrest_last_available_backup_timestamp` | gauge | UNIX timestamp of the most recent successfully completed backup. `0` when the stanza holds no successful backup. |
| `cnpg_pgbackrest_last_collection_timestamp` | gauge | UNIX timestamp of the last successful read of the pgBackRest backup catalog. |
| `cnpg_pgbackrest_collection_error` | gauge | `1` when the last attempt to read the backup catalog failed, `0` otherwise. |

Backups that pgBackRest reports as incomplete or failed are ignored, so both
timestamps only ever reflect a backup that can actually be restored.

### Reading the values correctly

The four metrics are meant to be read together, because "there is no backup" and
"we could not find out whether there is a backup" are different problems:

- **Normal operation** — `cnpg_pgbackrest_collection_error` is `0` and the
  timestamps are current.
- **No backup yet** (fresh cluster, stanza not created yet) — the error gauge is
  `0` and both timestamps are `0`. The plugin did reach the repository; there is
  simply nothing to restore.
- **Collection failing, previous values known** — the error gauge is `1` and the
  timestamps keep their last known good values. `cnpg_pgbackrest_last_collection_timestamp`
  tells you how old those values are.
- **Collection failing, nothing ever collected** — the error gauge is `1` and the
  three timestamp metrics are **absent** rather than `0`. This is deliberate: an
  absent series is detectable with `absent()`, whereas a `0` would silently read
  as "last backup taken in January 1970" and skew any `time() - metric`
  expression.

A failed collection is reported through `cnpg_pgbackrest_collection_error`
rather than by failing the CNPG-I RPC, because CloudNativePG discards *all*
plugin metrics of a scrape whose `Collect` call returns an error — which would
take the failure indicator down along with everything else. Collection failures
additionally surface in the in-core
`cnpg_collector_collection_errors_total{collector="Collect.PluginMetrics"}`
counter only if the plugin returns an error, which this plugin intentionally
does not do.

### Example alerting rules

```yaml
groups:
  - name: pgbackrest
    rules:
      # No successful backup in the last 24 hours.
      - alert: PgbackrestBackupTooOld
        expr: |
          cnpg_pgbackrest_last_available_backup_timestamp > 0
            and
          time() - cnpg_pgbackrest_last_available_backup_timestamp > 86400
        for: 30m

      # A cluster with WAL archiving configured that never produced a backup.
      - alert: PgbackrestNoBackup
        expr: cnpg_pgbackrest_last_available_backup_timestamp == 0
        for: 6h

      # The plugin cannot read the backup catalog: credentials, network or
      # repository problem. Backup state is unknown, which is not the same as bad.
      - alert: PgbackrestCatalogUnreadable
        expr: cnpg_pgbackrest_collection_error == 1
        for: 30m

      # Values are stale even though collection is not reporting an error.
      - alert: PgbackrestMetricsStale
        expr: time() - cnpg_pgbackrest_last_collection_timestamp > 3600
        for: 15m
```

The `> 0` guard on `PgbackrestBackupTooOld` keeps the "no backup at all" case in
its own dedicated alert instead of having it fire as a 56-year-old backup.

## Collection cost and caching

Deriving these metrics requires reading the pgBackRest backup catalog, which
means running `pgbackrest info` — a process fork plus object store round trips.
Prometheus scrapes every 15 to 60 seconds, on every instance of every cluster,
while these timestamps change at most once per backup. Running the command on
each scrape would therefore mean a continuous stream of object store requests
for values that barely move, inside the synchronous `/metrics` handler of the
instance manager.

The plugin instead caches the catalog read for **5 minutes** by default, and
collapses concurrent scrapes into a single command execution. Each read is also
bounded by a **20 second** timeout: CloudNativePG invokes the `Collect` RPC with
a context that carries no deadline, so without an explicit bound a slow or
unreachable repository could stall the whole `/metrics` response — losing not
only these metrics but every other metric of that pod for the scrape.

Both values can be tuned per cluster through the `Archive`'s
`instanceSidecarConfiguration.env`:

```yaml
apiVersion: pgbackrest.cnpg.opera.com/v1
kind: Archive
metadata:
  name: pgbackrest-archive
spec:
  instanceSidecarConfiguration:
    env:
      - name: PGBACKREST_METRICS_CACHE_TTL
        value: "5m"
      - name: PGBACKREST_METRICS_TIMEOUT
        value: "20s"
  configuration:
    # ...
```

Both accept a Go duration string (`30s`, `5m`, `1h`). An unset, invalid or
non-positive value falls back to the default. Lowering the TTL increases
freshness at the cost of more object store traffic; there is no point setting it
below your scrape interval.

## Migrating from the in-core CloudNativePG metrics

When a cluster archives through this plugin rather than through the deprecated
in-core `spec.backup.barmanObjectStore`, CloudNativePG no longer populates the
backup metrics of its own collector. Update dashboards and alerts as follows:

| In-core metric | Plugin metric |
| --- | --- |
| `cnpg_collector_first_recoverability_point` | `cnpg_pgbackrest_first_recoverability_point` |
| `cnpg_collector_last_available_backup_timestamp` | `cnpg_pgbackrest_last_available_backup_timestamp` |
| `cnpg_collector_last_failed_backup_timestamp` | *not available yet — see below* |

### Known gap: no last failed backup timestamp

There is no replacement for `cnpg_collector_last_failed_backup_timestamp`.

The two metrics this plugin exposes are derived from what the repository
contains, and a backup that fails before producing anything leaves no trace in
`pgbackrest info`. Reporting it would require persisting the failure somewhere —
the approach taken by the Barman Cloud plugin, which records it in the status
subresource of its `ObjectStore` resource and reads it back at collection time.

Until then, alert on backup staleness
(`cnpg_pgbackrest_last_available_backup_timestamp`) rather than on individual
failures, and complement it with the in-core `cnpg_collector_*` metrics about
`Backup` objects, which remain populated by CloudNativePG.

## Relationship with pgbackrest_exporter

These metrics deliberately cover only the recovery window, which is what backup
alerting needs and what the in-core CloudNativePG metrics used to provide. They
are not a replacement for
[`pgbackrest_exporter`](https://github.com/woblerr/pgbackrest_exporter), which
exposes a much richer set — per-backup sizes, timings, repository status, WAL
archive status — along with ready-made Grafana dashboards.

The two are complementary rather than alternative: `pgbackrest_exporter` runs as
its own scrape target with no knowledge of the CloudNativePG `Cluster` or of the
`Archive` to stanza mapping, whereas these metrics arrive already correlated
with the cluster on its existing endpoint.
