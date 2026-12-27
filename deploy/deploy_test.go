package deploy_test

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/odvcencio/deltadb/server"
)

func TestDeltaDBK8sManifestLeastPrivilege(t *testing.T) {
	raw, err := os.ReadFile("deltadb-k8s.yaml")
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	yml := string(raw)
	required := []string{
		"apiVersion: cells.m31labs.dev/v1alpha1",
		"kind: CellPool",
		"replicas: 3",
		"runtimeClassName: cells",
		"automountServiceAccountToken: false",
		"runAsNonRoot: true",
		"allowPrivilegeEscalation: false",
		`drop:` + "\n                - \"ALL\"",
		"type: RuntimeDefault",
		"kind: NetworkPolicy",
		`kuda.m31labs.dev/allowed-net-caps: "/net/tcp:rw"`,
		`kuda.m31labs.dev/uses: "/fs/data:rw,/io/stdout:wo,/net/tcp:rw"`,
		`kuda.m31labs.dev/unsafe-count: "0"`,
		`kuda.m31labs.dev/receipt-sha256: "`,
		`image: "ghcr.io/odvcencio/deltadb:v0.1.0"`,
		"containerPort: 5432",
		`memory: "256Mi"`,
		`cpu: "4"`,
		`ephemeral-storage: "1024Mi"`,
	}
	for _, want := range required {
		if !strings.Contains(yml, want) {
			t.Errorf("manifest missing required directive %q", want)
		}
	}
	if strings.Contains(yml, "privileged: true") || strings.Contains(yml, "hostNetwork: true") {
		t.Fatal("manifest must not request privileged or hostNetwork access")
	}
	// Verify receipt-sha256 value is non-empty 64-char hex.
	for _, line := range strings.Split(yml, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "kuda.m31labs.dev/receipt-sha256:") {
			val := strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "kuda.m31labs.dev/receipt-sha256:")), `"`)
			if len(val) != 64 {
				t.Fatalf("unexpected receipt-sha256 length %d: %q", len(val), val)
			}
		}
	}
	// Ensure workload descriptor exists and matches declared budget/capabilities.
	kd, err := os.ReadFile(filepath.Join(".", "deltadb_cell.kd"))
	if err != nil {
		t.Fatalf("read deltadb_cell.kd: %v", err)
	}
	for _, want := range []string{"@budget(arena = 256MiB, threads = 4, disk_write = 1GiB)", "uses /net/tcp:rw, /fs/data:rw, /io/stdout:wo"} {
		if !strings.Contains(string(kd), want) {
			t.Errorf("deltadb_cell.kd missing %q", want)
		}
	}
}

func pgFrame(kind byte, body string) []byte {
	var out bytes.Buffer
	if kind != 0 {
		out.WriteByte(kind)
	}
	_ = binary.Write(&out, binary.BigEndian, uint32(len(body)+4))
	out.WriteString(body)
	return out.Bytes()
}

func pgRoundTrip(t *testing.T, c net.Conn, r *bufio.Reader, req []byte) ([]string, [][]string, string) {
	t.Helper()
	if _, err := c.Write(req); err != nil {
		t.Fatalf("write pg request: %v", err)
	}
	var cols []string
	var rows [][]string
	var tag string
	for {
		kind, err := r.ReadByte()
		if err != nil {
			t.Fatalf("read pg frame type: %v", err)
		}
		var n uint32
		if err := binary.Read(r, binary.BigEndian, &n); err != nil || n < 4 {
			t.Fatalf("read pg frame len: n=%d err=%v", n, err)
		}
		body := make([]byte, n-4)
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("read pg frame body: %v", err)
		}
		switch kind {
		case 'T':
			count := int(binary.BigEndian.Uint16(body[:2]))
			pos := 2
			for range count {
				end := bytes.IndexByte(body[pos:], 0)
				cols = append(cols, string(body[pos:pos+end]))
				pos += end + 1 + 18
			}
		case 'D':
			count := int(binary.BigEndian.Uint16(body[:2]))
			pos := 2
			row := make([]string, count)
			for i := range count {
				l := int32(binary.BigEndian.Uint32(body[pos:]))
				pos += 4
				if l >= 0 {
					row[i] = string(body[pos : pos+int(l)])
					pos += int(l)
				}
			}
			rows = append(rows, row)
		case 'C':
			tag = strings.TrimSuffix(string(body), "\x00")
		case 'E':
			t.Fatalf("unexpected PG error frame: %q", body)
		case 'Z':
			return cols, rows, tag
		}
	}
}

func TestDeltaDBDLiveDeploySmoke(t *testing.T) {
	srv, err := server.Open(server.Config{
		DataDir:  t.TempDir(),
		PGAddr:   "127.0.0.1:0",
		RESPAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("open server: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}

	// RESP3/RESP2 PING
	rc, err := net.DialTimeout("tcp", srv.RESPAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial RESP: %v", err)
	}
	defer rc.Close()
	if _, err := rc.Write([]byte("PING\r\n")); err != nil {
		t.Fatalf("write PING: %v", err)
	}
	rr := bufio.NewReader(rc)
	line, err := rr.ReadString('\n')
	if err != nil || line != "+PONG\r\n" {
		t.Fatalf("PING reply=%q err=%v", line, err)
	}

	// PGWire v3 smoke
	pc, err := net.DialTimeout("tcp", srv.PGAddr(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial PG: %v", err)
	}
	defer pc.Close()
	pr := bufio.NewReader(pc)
	pgRoundTrip(t, pc, pr, pgFrame(0, "\x00\x03\x00\x00user\x00demo\x00database\x00deltadb\x00\x00"))

	_, rows, _ := pgRoundTrip(t, pc, pr, pgFrame('Q', "SELECT version()\x00"))
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] == "" {
		t.Fatalf("SELECT version() returned %v", rows)
	}
	pgRoundTrip(t, pc, pr, pgFrame('Q', "CREATE TABLE widgets (id INT PRIMARY KEY, name TEXT)\x00"))
	pgRoundTrip(t, pc, pr, pgFrame('Q', "INSERT INTO widgets VALUES (1, 'alpha')\x00"))
	_, rows, _ = pgRoundTrip(t, pc, pr, pgFrame('Q', "SELECT id, name FROM widgets WHERE id = 1\x00"))
	if len(rows) != 1 || rows[0][0] != "1" || rows[0][1] != "alpha" {
		t.Fatalf("SELECT widgets returned %v", rows)
	}
	pgRoundTrip(t, pc, pr, pgFrame('Q', "VEC_UPSERT(10, 1, 1, [12, 8])\x00"))
	_, rows, _ = pgRoundTrip(t, pc, pr, pgFrame('Q', "VEC_SEARCH(1, 5, [1, 0])\x00"))
	if len(rows) != 1 || rows[0][0] != "10" {
		t.Fatalf("VEC_SEARCH returned %v", rows)
	}
	_, _, tag := pgRoundTrip(t, pc, pr, pgFrame('Q', "CHECKPOINT\x00"))
	if tag != "CHECKPOINT" {
		t.Fatalf("CHECKPOINT tag=%q", tag)
	}
	cols, rows, _ := pgRoundTrip(t, pc, pr, pgFrame('Q', "SHOW deltadb.status\x00"))
	if len(cols) != 2 || len(rows) == 0 {
		t.Fatalf("SHOW deltadb.status cols=%v rows=%v", cols, rows)
	}
	status := map[string]string{}
	for _, row := range rows {
		status[row[0]] = row[1]
	}
	for _, key := range []string{"append_lsn", "durable_lsn", "snapshot_lsn", "wal_bytes", "tables", "vectors"} {
		if status[key] == "" {
			t.Errorf("SHOW deltadb.status missing key %q", key)
		}
	}
	if status["tables"] != "1" || status["vectors"] != "1" {
		t.Fatalf("unexpected counts in status: %v", status)
	}
}
