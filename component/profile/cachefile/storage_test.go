package cachefile

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/metacubex/bbolt"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/vmihailenco/msgpack/v5"
)

func openTestCacheFile(t *testing.T) *CacheFile {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "cache.db")
	db, err := bbolt.Open(dbPath, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &CacheFile{DB: db}
}

func TestStorageFastPathAndEviction(t *testing.T) {
	cf := openTestCacheFile(t)

	// Fast path under limit (including overwrite).
	cf.SetStorage("k1", []byte("hello"))
	cf.SetStorage("k1", []byte("world"))
	if got := cf.GetStorage("k1"); !bytes.Equal(got, []byte("world")) {
		t.Fatalf("GetStorage(k1) = %q, want %q", got, "world")
	}

	// Over-limit insertion triggers exact decode, corrupted cleanup, and oldest-first eviction.
	oldPayload, err := msgpack.Marshal(StorageData{
		Data: bytes.Repeat([]byte("a"), 600*1024),
		Time: time.Now().Add(-2 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	newPayload, err := msgpack.Marshal(StorageData{
		Data: bytes.Repeat([]byte("b"), 300*1024),
		Time: time.Now().Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cf.DB.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(bucketStorage)
		if err != nil {
			return err
		}
		if err := b.Put([]byte("old"), oldPayload); err != nil {
			return err
		}
		if err := b.Put([]byte("new"), newPayload); err != nil {
			return err
		}
		return b.Put([]byte("corrupt"), []byte("not-msgpack"))
	}); err != nil {
		t.Fatal(err)
	}

	incoming := bytes.Repeat([]byte("c"), 400*1024)
	cf.SetStorage("incoming", incoming)

	if cf.GetStorage("old") != nil {
		t.Fatal("expected oldest entry to be evicted")
	}
	if cf.GetStorage("corrupt") != nil {
		t.Fatal("expected corrupted entry to be deleted")
	}
	if got := cf.GetStorage("new"); len(got) != 300*1024 {
		t.Fatalf("expected newer entry to survive, got len=%d", len(got))
	}
	if got := cf.GetStorage("incoming"); !bytes.Equal(got, incoming) {
		t.Fatalf("incoming mismatch: len=%d", len(got))
	}
}

func TestETagUpdateRoundTrip(t *testing.T) {
	cf := openTestCacheFile(t)
	now := time.Now().Truncate(time.Second)
	want := EtagWithHash{
		Hash: utils.MakeHash([]byte("payload")),
		ETag: `"etag-123"`,
		Time: now,
	}
	cf.SetETagWithHash("https://example.com/rules.yaml", want)
	got := cf.GetETagWithHash("https://example.com/rules.yaml")
	if got.ETag != want.ETag || got.Hash != want.Hash || !got.Time.Equal(want.Time) {
		t.Fatalf("GetETagWithHash got %+v, want %+v", got, want)
	}
}
