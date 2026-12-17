package memconservative

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func buildGeoRecord(code string, payloadSize int) []byte {
	var inner []byte
	inner = protowire.AppendTag(inner, 1, protowire.BytesType)
	inner = protowire.AppendString(inner, code)
	inner = protowire.AppendTag(inner, 2, protowire.BytesType)
	inner = protowire.AppendBytes(inner, bytes.Repeat([]byte("a"), payloadSize))

	var outer []byte
	outer = protowire.AppendTag(outer, 1, protowire.BytesType)
	outer = protowire.AppendBytes(outer, inner)
	return outer
}

func buildSyntheticGeoFixture(records int, targetCode string) ([]byte, []byte) {
	var buf bytes.Buffer
	var wantInner []byte
	for i := 0; i < records; i++ {
		code := fmt.Sprintf("SITE-%04d", i)
		payloadSize := 64
		if i%25 == 0 {
			// Exceed 16 KiB buffer to exercise seek/discard across buffer boundaries.
			payloadSize = 20 * 1024
		}
		if i == records-1 {
			code = targetCode
		}
		rec := buildGeoRecord(code, payloadSize)
		buf.Write(rec)
		if code == targetCode {
			// Unwrap outer tag + varint to get inner GeoSite message bytes.
			_, n := protowire.ConsumeVarint(rec[1:])
			wantInner = rec[1+n:]
		}
	}
	return buf.Bytes(), wantInner
}

func TestEmitBytesFixtures(t *testing.T) {
	fixture, want := buildSyntheticGeoFixture(200, "CN")

	got, err := emitBytes(bytes.NewReader(fixture), "cn")
	if err != nil {
		t.Fatalf("emitBytes tail match error = %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("emitBytes tail mismatch: len=%d, want=%d", len(got), len(want))
	}

	// Missing code must return errCodeNotFound.
	if _, err := emitBytes(bytes.NewReader(fixture), "MISSING"); !errors.Is(err, errCodeNotFound) {
		t.Fatalf("missing code err = %v, want errCodeNotFound", err)
	}

	// Truncated matched record payload must return errFailedToReadExpectedLenBytes.
	trunc := append([]byte(nil), buildGeoRecord("TARGET", 128)...)
	trunc = trunc[:len(trunc)-10]
	if _, err := emitBytes(bytes.NewReader(trunc), "TARGET"); !errors.Is(err, errFailedToReadExpectedLenBytes) {
		t.Fatalf("truncated match err = %v, want errFailedToReadExpectedLenBytes", err)
	}

	// Invalid tag must return errInvalidGeodataFile.
	if _, err := emitBytes(bytes.NewReader([]byte{0x08, 0x01}), "CN"); !errors.Is(err, errInvalidGeodataFile) {
		t.Fatalf("invalid tag err = %v, want errInvalidGeodataFile", err)
	}

	// Malformed outer length < prefixLength must return errInvalidGeodataFile cleanly.
	malformed := []byte{10, 2, 10, 4, 'T', 'E', 'S', 'T'}
	if _, err := emitBytes(bytes.NewReader(malformed), "TEST"); !errors.Is(err, errInvalidGeodataFile) {
		t.Fatalf("malformed length<prefixLength err = %v, want errInvalidGeodataFile", err)
	}

	// Matched large record (> 16 KiB) at head / middle must cross buffer cleanly.
	largeHead := buildGeoRecord("HEADBIG", 24*1024)
	_, hn := protowire.ConsumeVarint(largeHead[1:])
	wantHead := largeHead[1+hn:]
	largeMid := buildGeoRecord("MIDBIG", 20*1024)
	_, mn := protowire.ConsumeVarint(largeMid[1:])
	wantMid := largeMid[1+mn:]
	multi := append(append([]byte{}, largeHead...), largeMid...)
	multi = append(multi, buildGeoRecord("TAIL", 128)...)
	if gotHead, err := emitBytes(bytes.NewReader(multi), "headbig"); err != nil || !bytes.Equal(gotHead, wantHead) {
		t.Fatalf("large head match failed: err=%v len=%d want=%d", err, len(gotHead), len(wantHead))
	}
	if gotMid, err := emitBytes(bytes.NewReader(multi), "MIDBIG"); err != nil || !bytes.Equal(gotMid, wantMid) {
		t.Fatalf("large mid match failed: err=%v len=%d want=%d", err, len(gotMid), len(wantMid))
	}

	// Overlong varint (> 10 continuation bytes) must fail fast with errInvalidGeodataVarintLength.
	overlongVarint := append([]byte{10}, bytes.Repeat([]byte{0x80}, 11)...)
	if _, err := emitBytes(bytes.NewReader(overlongVarint), "CN"); !errors.Is(err, errInvalidGeodataVarintLength) {
		t.Fatalf("overlong varint err = %v, want errInvalidGeodataVarintLength", err)
	}

	// EOF inside record header after outer tag 10 must report truncation, not errCodeNotFound.
	if _, err := emitBytes(bytes.NewReader([]byte{10}), "CN"); !errors.Is(err, errFailedToReadExpectedLenBytes) {
		t.Fatalf("header EOF err = %v, want errFailedToReadExpectedLenBytes", err)
	}
}

func BenchmarkEmitBytesTailMatch(b *testing.B) {
	fixture, _ := buildSyntheticGeoFixture(200, "CN")
	r := bytes.NewReader(fixture)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Seek(0, 0); err != nil {
			b.Fatal(err)
		}
		if _, err := emitBytes(r, "CN"); err != nil {
			b.Fatal(err)
		}
	}
}
