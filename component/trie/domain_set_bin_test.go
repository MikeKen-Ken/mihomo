package trie

import (
	"bytes"
	"fmt"
	"testing"
)

func TestDomainSetHasZeroAllocAndBinRoundTrip(t *testing.T) {
	tr := New[struct{}]()
	domains := []string{
		"+.example.com",
		"exact.test.org",
		"*.wildcard.net",
	}
	for i := 0; i < 2000; i++ {
		domains = append(domains, fmt.Sprintf("+.d-%d.cn", i))
	}
	for _, d := range domains {
		if err := tr.Insert(d, struct{}{}); err != nil {
			t.Fatalf("insert %s: %v", d, err)
		}
	}
	ds := tr.NewDomainSet()
	var buf bytes.Buffer
	if err := ds.WriteBin(&buf); err != nil {
		t.Fatalf("WriteBin: %v", err)
	}
	restored, err := ReadDomainSetBin(&buf)
	if err != nil {
		t.Fatalf("ReadDomainSetBin: %v", err)
	}

	checks := []struct {
		domain string
		want   bool
	}{
		{"sub.example.com", true},
		{"example.com", true},
		{"exact.test.org", true},
		{"sub.exact.test.org", false},
		{"a.wildcard.net", true},
		{"foo.d-1999.cn", true},
		{"nope.invalid", false},
	}
	for _, tc := range checks {
		got1 := ds.Has(tc.domain)
		got2 := restored.Has(tc.domain)
		gotM, pat := restored.HasWithMatch(tc.domain)
		if got1 != tc.want || got2 != tc.want || gotM != tc.want {
			t.Fatalf("domain=%s got=(%v,%v,%v) want=%v", tc.domain, got1, got2, gotM, tc.want)
		}
		if tc.want && pat == "" {
			t.Fatalf("expected non-empty matched pattern for %s", tc.domain)
		}
	}

	allocs := testing.AllocsPerRun(100, func() {
		if !restored.Has("sub.example.com") {
			t.Fatal("expected hit")
		}
	})
	if allocs != 0 {
		t.Fatalf("DomainSet.Has suffix hit allocs = %v, want 0", allocs)
	}
}
