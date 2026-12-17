# Argo CD periodic reconciliation stall: diagnosis and fix

**Environment:** OpenShift on bare metal, OpenShift GitOps (Argo CD), single managed cluster (in-cluster), application controller limited to 166 namespaces, ~253 Applications.

---

## 1. Symptom

- Argo CD becomes very slow on a regular cycle.
- The reconciliation queue depth (`workqueue_depth{name="app_reconciliation_queue"}`) stays near 0 most of the time. Then it **jumps to ~253 and stays flat for ~36 minutes**.
- Right after the controller logs `Cluster successfully synced`, the queue drains to ~0 within about 2 minutes.
- There are no controller restarts and no updates to the cluster Secret, ConfigMaps or certificates around that time.

## 2. Root cause (summary)

The stall is Argo CD's **periodic full cluster cache sync**, and on this cluster the sync is very slow:

| Observation | Explanation |
|---|---|
| Start of one full sync to the start of the next = **12h 36m** | The default 12h resync interval, which starts counting when a sync *finishes*, plus the **36-minute** sync |
| Queue flat at 253 for 36 min | The sync holds the cluster cache's write lock. Every app reconciliation needs to read the cache, so all of them wait |
| Queue drains in ~2 min after `Cluster successfully synced` | The lock is released and the waiting reconciliations run quickly |

The sync is slow because of **how many requests it makes**, not how much data it transfers:

```
list + watch requests per full sync ≈ (namespaces watched) × (namespaced API types watched)
                                    ≈ 166 × (100–200 types on a typical OpenShift cluster)
                                    ≈ 15,000 – 30,000 lists, plus the same number of watches
```

The controller's Kubernetes client is rate-limited on the client side (default 50 queries/s, burst 100). The API server's list latency was also high: p99 around 18s for Secret and ConfigMap lists. Together these stretch the sync to about 36 minutes.

A healthy full sync takes **seconds to a few minutes**. Anything over about 5 minutes points to a problem.

---

## 3. How Argo CD's cluster cache works

Argo CD runs three loops at different speeds:

| Loop | How often | What it does |
|---|---|---|
| **App reconciliation** (the "constant sync") | Every 3 min (`timeout.reconciliation`) and on Git webhooks | Renders the manifests from Git and compares them with the live state **held in the cache**. It does not query the cluster for live state. |
| **Watches** | Continuous | One long-lived watch stream per API type, or per type *and namespace* when the controller is limited to namespaces. Each create, update or delete is applied to the cache as it happens. Each watch is also restarted every ~10 min (`ARGOCD_CLUSTER_CACHE_WATCH_RESYNC_DURATION`), which re-lists that one type. |
| **Full cluster sync** | When the controller starts, then every `ARGOCD_CLUSTER_CACHE_RESYNC_DURATION` (default **12h** in recent versions, 24h in older ones), counted from the end of the previous sync | Throws the cache away and rebuilds it from the cluster. |

### 3.1 What happens during a full sync

1. **Take the cache's write lock.** No reconciliation can read the cache until step 6.
2. **Stop all existing watches and clear the cache.**
3. **Rediscover the cluster.** Read the server version and the API types (including CRDs and aggregated APIs), then apply `resource.inclusions` / `resource.exclusions`.
4. **List everything.** Page through each API type 500 objects at a time (`ARGOCD_CLUSTER_CACHE_LIST_PAGE_SIZE`). With a namespace list, this is done separately in **each namespace**. Lists run in parallel, up to `ARGOCD_CLUSTER_CACHE_LIST_SEMAPHORE` (default 50) at once, and are subject to the client QPS limit.
   - Objects are fetched **in full as JSON**, including Secret and ConfigMap data.
   - Argo CD keeps the full manifest only for resources an app manages (they carry the tracking label or annotation). For everything else it keeps a small summary: identity, owner references and health information.
5. **Rebuild the parent–child links** (Deployment → ReplicaSet → Pod, and operator resources → their children) used for the resource tree and health.
6. **Start new watches** from the point each list ended, record the sync time, and **release the lock**. Queued reconciliations then run.

### 3.2 Why a full sync is needed when watches already keep the cache current

Watches keep the cache close to right, not guaranteed right. The full sync corrects drift caused by:

- **Missed events.** Watch connections drop, and streams can fall behind etcd's history and be rejected (`410 Gone`). Changes during the gap can be missed. Missed deletes are the worst case: the cache keeps objects that no longer exist.
- **Dead watches.** A connection can stay open while no longer delivering events, for example a half-open TCP connection. The cache then goes stale with no error.
- **Changes to API types.** CRDs and aggregated APIs are added, removed or change version.
- **Bugs in incremental updates.** Errors can slowly build up in cached objects or the parent–child links.

It is a safety net. Running it less often (for example every 24h) is low-risk. Turning it off completely is not recommended: drift would remain until the controller restarts, and not every version may support setting it to 0.

---

## 4. Diagnostic procedure (reference)

### 4.1 Line up the queue with the cache

Put these on one Grafana dashboard with a shared crosshair, over a range of at least 2 days:

```promql
# A: reconciliation queue depth
sum by (pod) (workqueue_depth{namespace="<argocd-ns>", name="app_reconciliation_queue"})

# B: cluster cache age in hours (drops to 0 when the cache is rebuilt)
max by (server) (argocd_cluster_cache_age_seconds{namespace="<argocd-ns>"}) / 3600

# C: controller restarts
sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace="<argocd-ns>", pod=~".*application-controller.*"}[5m]))
```

Set **Min interval** to `30s` so short spikes aren't averaged away.

### 4.2 Find the sync in the controller logs

```bash
oc logs -n <argocd-ns> <application-controller-pod> --since=26h \
  | grep -Ei 'start syncing cluster|cluster successfully synced'
```

- Time between start and "successfully synced" = how long the sync takes.
- Time between one start and the next = resync interval + sync duration.

### 4.3 Look for throttling, retries and expired lists

```bash
oc logs -n <argocd-ns> <application-controller-pod> --since=13h \
  | grep -Ei 'client-side throttling|410|expired|too old|retry|failed to list|timeout'
```

| Pattern | Meaning |
|---|---|
| Many `client-side throttling` lines | The QPS limit is the bottleneck. Reduce the number of types or raise QPS/burst. |
| `Expired` / `too old resource version` | Paginated lists outlast their continue token and restart from the beginning. Make lists faster or smaller. |
| `failed to list` / `timeout` on one kind | That API is broken or slow. Exclude it or fix it. |

### 4.4 Size of the request problem

```bash
# Namespaced, watchable API types
oc api-resources --namespaced=true --verbs=list,watch -o name | wc -l
# × number of namespaces watched = lists per full sync (and the same number of watches)

# What Argo CD is caching (Prometheus)
argocd_cluster_api_resource_objects
argocd_cluster_api_resources
```

> `argocd admin cluster stats` reads these figures from Redis. Under OpenShift GitOps, pass the
> instance's Redis Service explicitly: `--redis <instance>-redis.<ns>.svc:6379`.

### 4.5 API server and etcd health

```promql
# Slowest LIST requests by resource, during a sync
topk(15, histogram_quantile(0.99,
  sum by (le, resource, group) (rate(apiserver_request_duration_seconds_bucket{verb="LIST"}[5m]))))

# etcd disk latency (p99 targets: WAL fsync < ~10ms, backend commit < ~25ms)
histogram_quantile(0.99, sum by (le, instance) (rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le, instance) (rate(etcd_disk_backend_commit_duration_seconds_bucket[5m])))

# etcd DB size vs space in use (a large gap means it needs defragmenting)
etcd_mvcc_db_total_size_in_bytes
etcd_mvcc_db_total_size_in_use_in_bytes
```

### 4.6 Controller CPU and memory during the sync

```promql
# Fraction of time CPU was throttled (anything above ~0.2 is significant)
sum(rate(container_cpu_cfs_throttled_periods_total{namespace="<argocd-ns>", pod=~".*application-controller.*"}[5m]))
/ sum(rate(container_cpu_cfs_periods_total{namespace="<argocd-ns>", pod=~".*application-controller.*"}[5m]))

# Memory used vs limit
sum(container_memory_working_set_bytes{namespace="<argocd-ns>", pod=~".*application-controller.*", container!=""})
sum(kube_pod_container_resource_limits{namespace="<argocd-ns>", pod=~".*application-controller.*", resource="memory"})
```

### 4.7 Things ruled out during this investigation

- Controller restarts, OOMKills or probe failures
- Updates to the cluster Secret, `argocd-cm`, `argocd-secret` or other settings objects. A log line about `argocd-notifications-cm` turned out to be unrelated.
- cert-manager certificate renewals
- Service mesh sidecars, eBPF datapath, managed control plane
- Events (already excluded by default)
- Total data size. Cluster-wide there were ~15k ConfigMaps (~259 MB) and ~10k Secrets (~129 MB). That's moderate, and on its own it doesn't explain 36 minutes.

---

## 5. Fixes

In order of impact. Under OpenShift GitOps, set everything through the **`ArgoCD` custom resource**, not the StatefulSet or `argocd-cm` directly, because the operator undoes direct edits.

### 5.1 Reduce the number of API types watched (biggest effect)

With a namespace list, every namespaced type costs `N namespaces` lists and watches, **even if it has no objects** in those namespaces. Dropping a namespaced type saves 166 lists and 166 watches.

Use **exclusions for unused API groups** (section 6) rather than an inclusion allowlist. New operators are then tracked automatically, with no upkeep.

### 5.2 Raise the client rate limit

```yaml
spec:
  controller:
    env:
      - name: ARGOCD_K8S_CLIENT_QPS
        value: "200"
      - name: ARGOCD_K8S_CLIENT_BURST
        value: "400"
```

Raise this in steps and watch the API server and etcd metrics in 4.5. The API server is already slow, so don't simply move the bottleneck onto it.

### 5.3 Allow more lists in parallel (only after 5.2)

```yaml
      - name: ARGOCD_CLUSTER_CACHE_LIST_SEMAPHORE
        value: "100"     # default 50
```

### 5.4 Run the full sync less often (stop-gap)

```yaml
      - name: ARGOCD_CLUSTER_CACHE_RESYNC_DURATION
        value: "24h"
```

This halves how often the stall happens. It doesn't make the sync faster.

### 5.5 Give the controller enough CPU and memory

If 4.6 shows CPU throttling or memory near the limit during the sync:

```yaml
spec:
  controller:
    resources:
      requests: { cpu: "2", memory: 4Gi }
      limits:   { cpu: "4", memory: 6Gi }
```

Size these from what you observe **during a sync**, not from the steady-state usage.

### 5.6 Cluster-side cleanup (if 4.5 shows a problem)

- Trim Helm release history (`helm.sh/release.v1` Secrets). Set `--history-max` or `maxHistory`.
- Find and fix components that flood events or write large ConfigMaps.
- Move etcd to fast, dedicated SSD or NVMe if fsync or commit latency is high. Check that automatic defragmentation is keeping up.

### 5.7 Target

A full sync of **a few minutes at most**. Then the 12-hour resync is a short blip instead of a 36-minute outage.

---

## 6. Building the exclusion list safely

### 6.1 Why exclusions instead of an allowlist

| | `resourceInclusions` (allowlist) | `resourceExclusions` for unused groups (denylist) |
|---|---|---|
| Speed-up | Largest | Most of the same |
| New operator / CRD added | **Not tracked until someone adds it.** Manifests of that kind aren't applied or shown. | Tracked automatically |
| Upkeep | Every new kind | Review occasionally |
| Failure mode | Apps silently partly unmanaged | Sync a little slower |

**Safety rule:** excluding a kind never changes or deletes anything in the cluster. Argo CD only stops watching it. The worst outcome is that Argo CD stops managing something, never that it removes something.

### 6.2 Collect the groups in use today

"In use" has three sources: (1) kinds apps manage now, (2) kinds in Git that aren't deployed at the moment, such as hooks, and (3) child kinds Argo CD uses for health and the resource tree.

```bash
#!/usr/bin/env bash
set -euo pipefail
OUT=used-groups.txt
: > "$OUT"

# 1. Groups of resources apps manage now
oc get applications -A -o json \
  | jq -r '.items[].status.resources[]? | .group // ""' >> "$OUT"

# 2. Groups in rendered Git manifests (hooks, not-yet-deployed kinds)
for app in $(argocd app list -o name); do
  argocd app manifests "$app" --source git 2>/dev/null
done | yq -r 'select(.apiVersion) | .apiVersion' \
  | awk -F/ 'NF==2{print $1} NF==1{print ""}' >> "$OUT"

# 3. Groups in each app's resource tree (child kinds used for health and the UI)
TOKEN="$(argocd account generate-token)"     # or a token from your argocd context
SERVER="https://<argocd-route>"
for app in $(argocd app list -o name | sed 's#.*/##'); do
  curl -sk -H "Authorization: Bearer $TOKEN" \
    "$SERVER/api/v1/applications/$app/resource-tree" \
  | jq -r '.nodes[]? | .group // ""'
done >> "$OUT"
# If Applications live in more than one namespace, add ?appNamespace=<ns> to the URL.

sort -u "$OUT" -o "$OUT"

# Every API group on the cluster, minus the ones in use = candidates to exclude
oc api-versions | awk -F/ 'NF==2{print $1}' | sort -u > all-groups.txt
comm -23 all-groups.txt "$OUT" > exclude-candidates.txt

echo "In use:     $(grep -c . "$OUT" || true)"
echo "Candidates: $(wc -l < exclude-candidates.txt)"
```

The core group (`""`) is always in use and never shows up as a candidate.

### 6.3 Review the candidates

Remove from `exclude-candidates.txt` any group that:

- you know teams will deploy soon (a new operator being rolled out)
- holds **cluster-scoped kinds apps create**: `apiextensions.k8s.io` (CRDs), `rbac.authorization.k8s.io`, `storage.k8s.io`, and `""`/`Namespace` if apps use `CreateNamespace=true`
- is used by custom health checks (`resource.customizations.health.*`)

### 6.4 Apply the change

Keep the defaults OpenShift GitOps already provides. Since 1.18 it fills in default exclusions for high-churn and controller-generated resources. Copy the existing list from the `ArgoCD` CR or `argocd-cm` first, then add your groups:

```yaml
spec:
  resourceExclusions: |
    # --- existing defaults (copied unchanged) ---
    # ...
    # --- unused API groups (generated from exclude-candidates.txt, reviewed) ---
    - apiGroups:
        - machine.openshift.io
        - metal3.io
        - operators.coreos.com
        - packages.operators.coreos.com
        # ...
      kinds: ["*"]
      clusters: ["*"]
```

> Exclusions are applied first, then inclusions. Use one mechanism, not both.

**Timing:** changing exclusions triggers a cache rebuild, which means one more full sync stall at the current speed. Apply it in a quiet period.

### 6.5 Check that existing apps aren't affected

```bash
snap() {
  oc get applications -A -o json | jq -r '.items[] |
    "\(.metadata.namespace)/\(.metadata.name) \(.status.sync.status) \(.status.health.status) \(.status.resources|length)"' | sort
}

snap > before.txt
# ...apply the change, wait for "Cluster successfully synced" in the controller log...
snap > after.txt
diff before.txt after.txt && echo "No change in sync, health or resource count"

# Any new warnings that mention exclusions
oc get applications -A -o json | jq -r '.items[] | select(.status.conditions) |
  .metadata.name as $n | .status.conditions[] | "\($n): \(.type): \(.message)"' | grep -i exclu || true
```

Then confirm the improvement:

- the time between `Start syncing cluster` and `Cluster successfully synced` (target: minutes)
- `argocd_cluster_api_resources` should drop
- at the next scheduled full sync, the queue depth only spikes briefly instead of staying flat at ~253

---

## 7. Gotchas

| Gotcha | Effect | Mitigation |
|---|---|---|
| A manifest in Git uses an excluded kind | Argo CD doesn't apply it, show it or detect drift on it | Step 2 of 6.2. Add a CI check (7.1). |
| Pruning of excluded kinds | Objects removed from Git are left behind; orphaned-resource warnings miss them | Don't exclude groups that apps manage |
| Child kinds excluded (Pods, ReplicaSets, Jobs, operator children) | Wrong health status, gaps in the UI tree, pod logs view broken | Step 3 of 6.2 keeps them |
| Hook kinds (Jobs, Pods) | Hooks don't run or aren't tracked | Step 2 of 6.2 |
| Cluster-scoped kinds apps create | CRDs, RBAC or Namespaces unmanaged | Review in 6.3 |
| Replacing the operator's default exclusions | Events, Leases and similar are watched again | Copy the defaults into your list (6.4) |
| Using both inclusions and exclusions | Hard to reason about | Use one |
| Applying the change | Triggers one full sync | Do it in a quiet period |
| New namespaces | With a namespace list, apps targeting an unlisted namespace fail | Label new namespaces (`argocd.argoproj.io/managed-by`) as part of onboarding |
| Each namespace multiplies cost | Every namespaced type costs N lists and watches | Keep the type count low. Consider sharding if N grows a lot. |

### 7.1 Ongoing safeguards

- **CI check on the GitOps repos:** render the manifests and fail the build if any `apiVersion` group is in the exclusion list.
- **Periodic re-run of 6.2** (for example monthly, or after installing an operator): new unused groups can be added to the exclusions, and anything that is now in use can be removed.
- **Alert on sync duration:** alert if the time between `Start syncing cluster` and `Cluster successfully synced` exceeds about 5 minutes. Use a log-based alert, or alert on `argocd_cluster_api_resources` growing.
- **Alert on queue depth staying high:** `workqueue_depth{name="app_reconciliation_queue"} > 50` for more than 5 minutes.

---

## 8. Quick reference: controller settings mentioned

| Setting | Default | Purpose |
|---|---|---|
| `timeout.reconciliation` (argocd-cm) | 3m | App reconciliation interval |
| `ARGOCD_CLUSTER_CACHE_RESYNC_DURATION` | 12h (recent versions) | Full cache rebuild interval, counted from the end of the last sync |
| `ARGOCD_CLUSTER_CACHE_WATCH_RESYNC_DURATION` | 10m | Per-type watch restart and re-list |
| `ARGOCD_CLUSTER_CACHE_LIST_PAGE_SIZE` | 500 | Objects per list page |
| `ARGOCD_CLUSTER_CACHE_LIST_SEMAPHORE` | 50 | Parallel lists |
| `ARGOCD_K8S_CLIENT_QPS` / `ARGOCD_K8S_CLIENT_BURST` | 50 / 100 | Client-side rate limit to the API server |

Check these names and defaults against the Argo CD version that ships with your OpenShift GitOps release before changing them.
