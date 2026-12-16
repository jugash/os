# Hosted Control Plane etcd Recovery: Lost Quorum (1 of 3 Members Good)

**Platform:** OpenShift Hosted Control Planes (HyperShift), bare metal
**Situation:** 3-member etcd. One member still has the full data. The other two members restarted on empty or wiped volumes and wrote partial WAL. Quorum is lost.
**Approach:** Snapshot the one good member, wipe all three members, and restore the snapshot as a new 3-member cluster.

> Steps 0 to 2 are non-destructive. **Do not go past Step 2 until two verified backups are safe off the cluster.**

---

## 0. Set variables

```bash
CLUSTER_NAME=<hosted-cluster>
HC_NS=clusters                       # namespace of the HostedCluster object
CP_NS="${HC_NS}-${CLUSTER_NAME}"     # control plane namespace
GOOD=etcd-N                          # the pod that still has the full data
```

Find the good member if you aren't sure which one it is:

```bash
oc get pods -l app=etcd -n ${CP_NS} -o wide
for p in etcd-0 etcd-1 etcd-2; do
  echo "== $p"; oc exec -n ${CP_NS} -c etcd $p -- du -sh /var/lib/data/member 2>/dev/null
done
oc get pvc -n ${CP_NS} | grep etcd
```

---

## 1. Freeze the control plane

Pause reconciliation so the HyperShift operator's automatic etcd recovery doesn't touch the good member. Stop the API servers so nothing writes during the restore.

```bash
oc patch -n ${HC_NS} hostedclusters/${CLUSTER_NAME} \
  -p '{"spec":{"pausedUntil":"true"}}' --type=merge

oc scale -n ${CP_NS} \
  deployment/kube-apiserver \
  deployment/openshift-apiserver \
  deployment/openshift-oauth-apiserver \
  --replicas=0
```

---

## 2. Back up the good member (two copies)

### 2a. Consistent snapshot

Snapshots are served by the local member, so this works without quorum.

```bash
oc exec -n ${CP_NS} -c etcd ${GOOD} -- env ETCDCTL_API=3 etcdctl \
  --cacert /etc/etcd/tls/etcd-ca/ca.crt \
  --cert   /etc/etcd/tls/client/etcd-client.crt \
  --key    /etc/etcd/tls/client/etcd-client.key \
  --endpoints=https://localhost:2379 \
  snapshot save /tmp/snapshot.db

oc cp -c etcd ${CP_NS}/${GOOD}:/tmp/snapshot.db ./etcd-snapshot.db
```

If the cert paths fail, list them with:
`oc exec -n ${CP_NS} -c etcd ${GOOD} -- ls -R /etc/etcd/tls`

### 2b. Raw data directory as a fallback

```bash
oc exec -n ${CP_NS} -c etcd ${GOOD} -- tar czf /tmp/data.tgz -C /var/lib data
oc cp -c etcd ${CP_NS}/${GOOD}:/tmp/data.tgz ./etcd-data-${GOOD}.tgz
```

If `snapshot save` hangs, the `data/member/snap/db` file inside this tarball can be used as the restore source with `--skip-hash-check`.

### 2c. Verify

```bash
etcdutl snapshot status ./etcd-snapshot.db -w table   # check revision and total keys look sane
ls -lh ./etcd-snapshot.db ./etcd-data-${GOOD}.tgz
```

**Checkpoint:** both files exist off-cluster and the snapshot status looks right. If `${GOOD}` is `etcd-0`, the next steps overwrite its volume.

---

## 3. Stop etcd and delete the bad volumes

```bash
oc scale -n ${CP_NS} statefulset/etcd --replicas=0
oc get pods -l app=etcd -n ${CP_NS}        # wait until none are left

oc delete -n ${CP_NS} pvc/data-etcd-1 pvc/data-etcd-2
```

`data-etcd-0` is kept and becomes the restore target, whichever member was good. The snapshot holds the good data.

---

## 4. Restore the snapshot into data-etcd-0

### 4a. Start a helper pod that mounts data-etcd-0

```bash
ETCD_IMAGE=$(oc get -n ${CP_NS} sts/etcd \
  -o jsonpath='{.spec.template.spec.containers[?(@.name=="etcd")].image}')

cat <<EOF | oc apply -n ${CP_NS} -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: etcd-data
spec:
  replicas: 1
  selector:
    matchLabels: {app: etcd-data}
  template:
    metadata:
      labels: {app: etcd-data}
    spec:
      containers:
      - name: access
        image: ${ETCD_IMAGE}
        command: ["/usr/bin/bash", "-c", "sleep infinity"]
        volumeMounts:
        - name: data
          mountPath: /var/lib
      volumes:
      - name: data
        persistentVolumeClaim:
          claimName: data-etcd-0
EOF

oc get pods -l app=etcd-data -n ${CP_NS} -w
DATA_POD=$(oc get -n ${CP_NS} pods -l app=etcd-data -o name | cut -d/ -f2)
```

On bare metal with local storage (LVMS or local-storage), `data-etcd-0` is pinned to one node. If the pod stays `Pending`, check that node.

### 4b. Restore

```bash
oc cp ./etcd-snapshot.db ${CP_NS}/${DATA_POD}:/var/lib/restored.snap.db

oc exec -n ${CP_NS} ${DATA_POD} -- rm -rf /var/lib/data

oc exec -n ${CP_NS} ${DATA_POD} -- etcdutl snapshot restore /var/lib/restored.snap.db \
  --data-dir=/var/lib/data --skip-hash-check \
  --name etcd-0 \
  --initial-cluster-token=etcd-cluster \
  --initial-advertise-peer-urls https://etcd-0.etcd-discovery.${CP_NS}.svc:2380 \
  --initial-cluster etcd-0=https://etcd-0.etcd-discovery.${CP_NS}.svc:2380,etcd-1=https://etcd-1.etcd-discovery.${CP_NS}.svc:2380,etcd-2=https://etcd-2.etcd-discovery.${CP_NS}.svc:2380

oc exec -n ${CP_NS} ${DATA_POD} -- ls -la /var/lib/data/member
oc exec -n ${CP_NS} ${DATA_POD} -- rm /var/lib/restored.snap.db
```

### 4c. Remove the helper

```bash
oc delete -n ${CP_NS} deployment/etcd-data
```

---

## 5. Bring the control plane back

```bash
oc scale -n ${CP_NS} statefulset/etcd --replicas=3
oc get pods -l app=etcd -n ${CP_NS} -w     # wait for all 3 Running and Ready
```

`etcd-1` and `etcd-2` start on fresh PVCs, and their init containers join them to the restored `etcd-0`.

Check cluster health:

```bash
oc exec -n ${CP_NS} -c etcd etcd-0 -- env ETCDCTL_API=3 etcdctl \
  --cacert /etc/etcd/tls/etcd-ca/ca.crt \
  --cert   /etc/etcd/tls/client/etcd-client.crt \
  --key    /etc/etcd/tls/client/etcd-client.key \
  --endpoints=https://localhost:2379 \
  endpoint health --cluster -w table
```

Restart the API servers and unpause:

```bash
oc scale -n ${CP_NS} \
  deployment/kube-apiserver \
  deployment/openshift-apiserver \
  deployment/openshift-oauth-apiserver \
  --replicas=3

oc patch -n ${HC_NS} hostedclusters/${CLUSTER_NAME} \
  -p '{"spec":{"pausedUntil":null}}' --type=merge
```

---

## 6. Verify the hosted cluster

```bash
oc get hostedcluster ${CLUSTER_NAME} -n ${HC_NS}
oc get pods -n ${CP_NS}

# with the hosted cluster's kubeconfig
oc get nodes
oc get co
oc get pods -A | grep -vE 'Running|Completed'
```

---

## 7. Rollback / if something goes wrong

- **The restore in Step 4 fails:** scale etcd to 0, start the helper pod again, and retry using the raw `db` file from `etcd-data-${GOOD}.tgz` (`data/member/snap/db`) with `--skip-hash-check`.
- **The new members don't join:** check the init container logs with `oc logs -n ${CP_NS} etcd-1 -c <init-container>` and check `etcdctl member list` on `etcd-0`.
- Keep both backup files until the cluster has been stable for several days.

---

## 8. Root cause and prevention

Find out why two members lost their volumes:

- Node events and reboots on the management cluster nodes that hosted `etcd-1` and `etcd-2`
- LVMS or local-storage state on those hosts (`lvs`, `vgs`, disk health, `dmesg`)
- Audit log entries for `delete` on `persistentvolumeclaims` / `persistentvolumes` in `${CP_NS}`
- The StorageClass reclaim policy (`oc get sc -o wide`). Consider `Retain` for etcd volumes.

Prevention:

- Schedule etcd backups for hosted clusters (OADP, or a CronJob running `etcdctl snapshot save` to object storage)
- Spread etcd members across different management nodes and disks
- Monitor etcd member health and alert on `etcd_server_has_leader == 0` or member count below 3
