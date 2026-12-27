package wal

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openTest(t *testing.T, dir string) *DiskWAL {
	t.Helper()
	w, err := Open(dir)
	must(t, err)
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	return w
}

func TestWALRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w := openTest(t, dir)
	r := Record{Kind: KindPut, Flags: 0x1234, TxID: 3, PageID: 4, Epoch: 5, HLC: 6, ActorID: 7, Payload: []byte("123456789")}
	i, err := w.AppendDurable(r)
	must(t, err)
	if i != 1 {
		t.Fatal(i)
	}
	r.LSN = 1
	must(t, w.Close())
	b, err := os.ReadFile(filepath.Join(dir, "active.wal"))
	must(t, err)
	le := binary.LittleEndian
	if len(b) != 89 || !bytes.Equal(b[:16], []byte{0x57, 0x43, 1, 1, 0x34, 0x12, 80, 0, 89, 0, 0, 0, 9, 0, 0, 0}) ||
		le.Uint32(b[72:]) != 0xe3069283 || le.Uint32(b[76:]) != crc32.Checksum(b[:76], crc32.MakeTable(crc32.Castagnoli)) {
		t.Fatalf("bad frame %x", b)
	}
	for j, v := range []uint64{1, 0, 3, 4, 5, 6, 7} {
		if le.Uint64(b[16+j*8:]) != v {
			t.Fatal(j)
		}
	}
	w = openTest(t, dir)
	rows, err := w.ReadAll()
	must(t, err)
	if !reflect.DeepEqual(rows, []Record{r}) || w.DurableLSN() != 1 {
		t.Fatal(rows)
	}
}

func TestAppendRequiresSync(t *testing.T) {
	w := openTest(t, t.TempDir())
	for i := uint64(1); i <= 2; i++ {
		got, err := w.Append(Record{Kind: KindPut})
		must(t, err)
		if got != i || w.AppendLSN() != i || w.DurableLSN() != 0 {
			t.Fatal(got)
		}
	}
	i, err := w.Sync()
	must(t, err)
	rows, err := w.ReadFrom(1)
	must(t, err)
	if i != 2 || w.DurableLSN() != 2 || rows[0].HLC == 0 || rows[1].HLC <= rows[0].HLC || rows[1].PrevLSN != 1 {
		t.Fatal(rows)
	}
}

func TestWALTailRecovery(t *testing.T) {
	for _, mode := range []string{"torn", "payload", "header"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			w := openTest(t, dir)
			for i := 0; i < 4; i++ {
				_, err := w.AppendDurable(Record{Kind: KindPut, Payload: bytes.Repeat([]byte{byte(i)}, 32)})
				must(t, err)
			}
			rows, err := w.ReadAll()
			must(t, err)
			must(t, w.Close())
			path := filepath.Join(dir, "active.wal")
			b, err := os.ReadFile(path)
			must(t, err)
			switch mode {
			case "torn":
				b = b[:len(b)-17]
			case "payload":
				b[len(b)-1] ^= 1
			case "header":
				b[len(b)-112+32] ^= 1
			}
			must(t, os.WriteFile(path, b, 0600))
			w = openTest(t, dir)
			got, err := w.ReadAll()
			must(t, err)
			if !reflect.DeepEqual(got, rows[:3]) || w.TruncatedBytes() != int64(len(b)-3*112) || w.DurableLSN() != 3 {
				t.Fatal(got, w.TruncatedBytes())
			}
			i, err := w.AppendDurable(Record{Kind: KindDelete})
			must(t, err)
			must(t, w.Close())
			w = openTest(t, dir)
			r, ok := w.RecordAt(4)
			if !ok || r.Kind != KindDelete || i != 4 || w.TruncatedBytes() != 0 {
				t.Fatal(r)
			}
		})
	}
}

func TestCheckpointPITR(t *testing.T) {
	dir := t.TempDir()
	w := openTest(t, dir)
	write := func(kind uint8, key, val string, hlc uint64) {
		_, err := w.AppendDurable(Record{Kind: kind, HLC: hlc, Payload: EncodeKVPayload(key, []byte(val))})
		must(t, err)
	}
	write(KindPut, "a", "one", 10)
	write(KindKVSet, "b", "two", 20)
	s := Checkpoint{SchemaV: 1, LSN: 2, HLC: 20, Term: 7, State: map[string][]byte{"a": []byte("one"), "b": []byte("two")}}
	must(t, w.WriteCheckpoint(s))
	write(KindDelete, "a", "", 30)
	write(KindKVSet, "c", "three", 40)
	write(KindKVDel, "b", "", 50)
	must(t, w.Close())
	w = openTest(t, dir)
	snap, ok, err := w.LoadCheckpoint()
	must(t, err)
	if !ok || !reflect.DeepEqual(snap, &s) {
		t.Fatal(snap)
	}
	for _, tc := range []struct {
		h, l uint64
		want map[string][]byte
	}{
		{10, 0, map[string][]byte{"a": []byte("one")}},
		{0, 1, map[string][]byte{"a": []byte("one")}},
		{20, 0, s.State}, {40, 3, map[string][]byte{"b": []byte("two")}},
		{0, 0, map[string][]byte{"c": []byte("three")}},
	} {
		got, err := w.ReplayPITR(tc.h, tc.l)
		must(t, err)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatal(tc, got)
		}
	}
	path := filepath.Join(dir, "checkpoint.snap")
	b, err := os.ReadFile(path)
	must(t, err)
	b[0] ^= 1
	must(t, os.WriteFile(path, b, 0600))
	if _, _, err = w.LoadCheckpoint(); err == nil {
		t.Fatal("accepted corrupt checkpoint")
	}
}

func TestTruncateFrom(t *testing.T) {
	dir := t.TempDir()
	w := openTest(t, dir)
	for i := 0; i < 4; i++ {
		_, err := w.Append(Record{Kind: KindRaftEntry, TxID: 1})
		must(t, err)
	}
	must(t, w.TruncateFrom(3))
	if w.AppendLSN() != 2 || w.DurableLSN() != 2 {
		t.Fatal(w.AppendLSN(), w.DurableLSN())
	}
	must(t, w.Close())
	w = openTest(t, dir)
	i, err := w.AppendDurable(Record{Kind: KindRaftEntry, TxID: 2})
	must(t, err)
	r, ok := w.RecordAt(i)
	if !ok || i != 3 || r.PrevLSN != 2 || r.TxID != 2 {
		t.Fatal(r)
	}
}
