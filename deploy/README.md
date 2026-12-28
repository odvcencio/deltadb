# Deploy DeltaDB 0.3.0

Build from the repository root with the standalone Linux/amd64 Kuda preview.
See the [build instructions](../README.md#build--run) and verify your release
before deployment. Set
`DELTADB_PASSWORD` through your secret manager before starting it.

```sh
kuda build -o deltadbd ./cmd/deltadbd
./deltadbd --data ./deltadb-data --pg 127.0.0.1:5432 --resp 127.0.0.1:6379
```

PGWire v3 and RESP2/RESP3 share one password. Either `--password VALUE` or
`--password=VALUE` overrides the environment. An empty or unset password
disables authentication. Prefer the environment because command arguments
can appear in process listings. Keep passwords short enough for the 16 KiB
request buffer, including framing.

Both protocols send passwords in cleartext. Use an encrypted tunnel or a
trusted private network. The daemon declines PostgreSQL SSL requests.
RESP clients can send `AUTH password` or `AUTH username password`. DeltaDB
ignores the username. Restrict Raft traffic to trusted peers on TCP 7100.

## One node with cells

1. Install the CellPool custom resource, its controller, the `cells` runtime
   class and a network plugin that enforces NetworkPolicy.
2. Create the namespace with `kubectl create namespace deltadb`.
3. Create Secret `deltadb-auth` with a nonempty `password` key in that namespace.
   Uncomment the `env` block in [the manifest](deltadb-k8s.yaml) to enable it.
4. For persistent data, replace `emptyDir: {}` with
   `persistentVolumeClaim: {claimName: deltadb-data}` and provision that claim.
   The default loses data when Kubernetes replaces the pod.
5. Run `kubectl apply -f deploy/deltadb-k8s.yaml`.

The Service accepts client traffic from pods in the same namespace. The
policy limits Raft to DeltaDB pods there. Keep the CellPool at one replica.
Increasing its replica count would start independent databases.

## Three nodes with a StatefulSet

Use a fresh namespace named `deltadb`. Apply the ServiceAccount, NetworkPolicy
and Service from the single-node manifest, omitting the CellPool. Create the
Secret as above. Use an IPv4 cluster with a default storage class. The example
requires an image with `/bin/sh` and `deltadbd` on PATH. If you package just
the binary, add a shell in a derived image and update the image reference.

1. Create one stable Service IP per ordinal before starting the pods. The
   headless Service below gives the pods DNS identities. Kuda's TCP dialer
   needs numeric IPv4 addresses, so the command uses Kubernetes Service
   environment variables for the other two peers. Keep these Services in
   place for the life of the cluster.

```sh
for i in 0 1 2; do
  kubectl -n deltadb apply -f - <<YAML
apiVersion: v1
kind: Service
metadata: {name: peer-$i}
spec:
  publishNotReadyAddresses: true
  selector: {statefulset.kubernetes.io/pod-name: deltadb-$i}
  ports: [{name: raft, port: 7100, targetPort: 7100}]
YAML
done
```

2. Save the following as `raft.yaml` and run `kubectl apply -f raft.yaml`.
   Each pod gets a separate volume and a positive Raft ID. The peer list
   excludes the local node. TCP probes check listener availability only.
   Direct writes to the leader.

```yaml
apiVersion: v1
kind: Service
metadata: {name: deltadb-headless, namespace: deltadb}
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector: {app.kubernetes.io/name: deltadb}
  ports: [{name: raft, port: 7100, targetPort: 7100}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: deltadb, namespace: deltadb}
spec:
  serviceName: deltadb-headless
  replicas: 3
  podManagementPolicy: Parallel
  selector:
    matchLabels: {app.kubernetes.io/name: deltadb}
  template:
    metadata:
      labels: {app.kubernetes.io/name: deltadb}
    spec:
      serviceAccountName: deltadb
      automountServiceAccountToken: false
      enableServiceLinks: true
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        fsGroup: 10001
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: deltadb
          image: ghcr.io/odvcencio/deltadb:v0.3.0
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: {drop: ["ALL"]}
          env:
            - name: DELTADB_PASSWORD
              valueFrom:
                secretKeyRef: {name: deltadb-auth, key: password}
            - name: POD_NAME
              valueFrom:
                fieldRef: {fieldPath: metadata.name}
          command: ["/bin/sh", "-ec"]
          args:
            - |
              : "${DELTADB_PASSWORD:?empty password}"
              a="${PEER_0_SERVICE_HOST:?}:7100"
              b="${PEER_1_SERVICE_HOST:?}:7100"
              c="${PEER_2_SERVICE_HOST:?}:7100"
              case "$POD_NAME" in
                deltadb-0) id=1; peers="$b,$c" ;;
                deltadb-1) id=2; peers="$a,$c" ;;
                deltadb-2) id=3; peers="$a,$b" ;;
                *) exit 1 ;;
              esac
              exec deltadbd --data /data --pg :5432 --resp :6379 --raft :7100 \
                --raft-id "$id" --peers "$peers"
          ports:
            - {name: pg, containerPort: 5432}
            - {name: resp, containerPort: 6379}
            - {name: raft, containerPort: 7100}
          readinessProbe:
            tcpSocket: {port: 5432}
            initialDelaySeconds: 3
            periodSeconds: 5
          livenessProbe:
            tcpSocket: {port: 5432}
            initialDelaySeconds: 30
            periodSeconds: 10
          volumeMounts: [{name: data, mountPath: /data}]
  volumeClaimTemplates:
    - metadata: {name: data}
      spec:
        accessModes: [ReadWriteOnce]
        resources:
          requests: {storage: 10Gi}
```
