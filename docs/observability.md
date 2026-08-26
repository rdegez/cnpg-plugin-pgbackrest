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

### Labels and aggregation

The plugin declares no labels, and the CloudNativePG exporter adds none of its
own, so these series only carry the labels your Prometheus attaches at scrape
time. With the PodMonitor that CloudNativePG generates, that means the standard
set — `namespace`, `pod`, `container`, `endpoint`, `job`, `instance` — and
**no `cluster` label**: the generated PodMonitor sets neither `podTargetLabels`
nor any relabel configuration. The PodMonitor is named after the cluster, so
`job` is what identifies it. Check the exact value in your own Prometheus, and
if you want a real `cluster` label, copy the `cnpg.io/cluster` pod label with
`spec.monitoring.podMonitorRelabelConfigs`.

Collection is **not** restricted to the primary: the instance manager exports
these metrics on every pod, and every pod reads the same stanza. A three
instance cluster therefore produces three identical series that differ only by
`pod`. Always aggregate before comparing against a threshold, otherwise every
alert fires once per instance:

```promql
max by (namespace, job) (cnpg_pgbackrest_last_available_backup_timestamp)
```

`max` rather than `avg` or `min` on purpose: right after a pod restarts its
cache is cold, and a pod that has not collected yet contributes nothing useful.

### Example alerting rules

```yaml
groups:
  - name: pgbackrest
    rules:
      # No successful backup in the last 24 hours, on a cluster that has
      # already produced at least one backup.
      - alert: PgbackrestBackupTooOld
        expr: |
          (
            max by (namespace, job) (cnpg_pgbackrest_last_available_backup_timestamp) > 0
          )
          and
          (
            time() - max by (namespace, job) (cnpg_pgbackrest_last_available_backup_timestamp) > 86400
          )
        for: 30m

      # A cluster that never produced a backup at all.
      - alert: PgbackrestNoBackup
        expr: max by (namespace, job) (cnpg_pgbackrest_last_available_backup_timestamp) == 0
        for: 6h

      # The plugin cannot read the backup catalog: credentials, network or
      # repository problem. The state of the backups is unknown, which is not
      # the same as bad.
      - alert: PgbackrestCatalogUnreadable
        expr: max by (namespace, job) (cnpg_pgbackrest_collection_error) == 1
        for: 30m

      # Values are stale even though collection reports no error.
      - alert: PgbackrestMetricsStale
        expr: |
          time() - max by (namespace, job) (cnpg_pgbackrest_last_collection_timestamp) > 3600
        for: 15m
```

Two things make these rules behave correctly rather than merely look correct.

The `> 0` guard on `PgbackrestBackupTooOld` keeps the "no backup at all" case in
its own alert, instead of having it fire as a backup that is 56 years old.

`PgbackrestCatalogUnreadable` is not optional. When a catalog read fails the
plugin keeps serving the last known good timestamps, so the two alerts above go
quiet while you have in fact stopped knowing anything about your backups. That
alert is what turns a silent blind spot into a visible one.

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
