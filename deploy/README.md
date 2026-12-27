# Deploying DeltaDB

DeltaDB ships as a single static `CGO_ENABLED=0` binary (`deltadbd`) with zero external Go dependencies, plus a least-privilege workload descriptor ([`deltadb_cell.kd`](deltadb_cell.kd)) and generated Kubernetes `CellPool` manifest ([`deltadb-k8s.yaml`](deltadb-k8s.yaml)).

## Standalone Binary

Build:

```sh
CGO_ENABLED=0 go build -o deltadbd ./cmd/deltadbd
```

Run a single durable node (PostgreSQL v3 on `:5432`, RESP3/RESP2 on `:6379`):

```sh
./deltadbd --data-dir ./deltadb-data --pg-addr 127.0.0.1:5432 --resp-addr 127.0.0.1:6379
```

Disable either listener by passing an empty string (for example `--resp-addr ""`).

## Three-Node Raft Cluster

Start three fixed-membership nodes pointing at the shared peer list (`--raft-id`, `--raft-addr`, `--peers`):

```sh
PEERS="1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103"
./deltadbd --data-dir ./node1 --pg-addr 127.0.0.1:5431 --resp-addr 127.0.0.1:6381 --raft-id 1 --raft-addr 127.0.0.1:7101 --peers "$PEERS" &
./deltadbd --data-dir ./node2 --pg-addr 127.0.0.1:5432 --resp-addr 127.0.0.1:6382 --raft-id 2 --raft-addr 127.0.0.1:7102 --peers "$PEERS" &
./deltadbd --data-dir ./node3 --pg-addr 127.0.0.1:5433 --resp-addr 127.0.0.1:6383 --raft-id 3 --raft-addr 127.0.0.1:7103 --peers "$PEERS" &
```

Writes sent to a follower return PostgreSQL SQLSTATE `25006` (with leader hint) or RESP `-READONLY leader=<id> addr=<addr>`. Snapshot compaction (`CHECKPOINT` over PGWire, `SAVE`/`BGSAVE` over RESP) truncates superseded WAL segments and streams `InstallSnapshot` to lagging followers.

## `cells` and k3s `CellPool` Deployment

[`deltadb-k8s.yaml`](deltadb-k8s.yaml) is generated directly from [`deltadb_cell.kd`](deltadb_cell.kd) with:

```sh
kuda k8s emit \
  --name deltadb \
  --namespace deltadb \
  --image ghcr.io/odvcencio/deltadb:v0.1.0 \
  --runtime cells \
  --cellpool \
  --port 5432 \
  --replicas 3 \
  --out deploy/deltadb-k8s.yaml \
  deploy/deltadb_cell.kd
```

Key security and resource defaults enforced by the emitted manifest:

- `kind: CellPool` (`apiVersion: cells.m31labs.dev/v1alpha1`) with `runtimeClassName: cells` and `replicas: 3`.
- `ServiceAccount` with `automountServiceAccountToken: false`.
- `runAsNonRoot: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`.
- Resource bounds matching `@budget(arena = 256MiB, threads = 4, disk_write = 1GiB)`: `memory: 256Mi`, `cpu: 4`, `ephemeral-storage: 1024Mi`.
- `NetworkPolicy` scoped to `/net/tcp:rw` (ingress TCP `5432`; egress DNS `53` and TCP `443`/`5432`).
- Receipt digest pinned in `kuda.m31labs.dev/receipt-sha256` with `unsafe-count: "0"`.

Apply on a k3s cluster with the `cells` runtime installed:

```sh
kubectl create namespace deltadb --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f deploy/deltadb-k8s.yaml
```

For clusters without the `CellPool` CRD, omit `--cellpool` when regenerating to emit a standard `Deployment` or wire three `StatefulSet` pods with persistent volumes and `--raft-id`/`--peers`.
