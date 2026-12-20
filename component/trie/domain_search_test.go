package trie_test

import (
	"testing"

	"github.com/metacubex/mihomo/component/trie"
	"github.com/stretchr/testify/assert"
)

func buildBenchTrie() *trie.DomainTrie[int] {
	tree := trie.New[int]()
	entries := []string{
		"example.com",
		"*.example.com",
		"sub.*.example.com",
		"+.foo.com",
		".example.net",
		"stun.l.google.com",
		"+.stun.*.*",
		"localhost",
		"mijia cloud",
	}
	for i, d := range entries {
		if err := tree.Insert(d, i+1); err != nil {
			panic(err)
		}
	}
	return tree
}

func TestDomainTrieSearchEdgeCases(t *testing.T) {
	tree := buildBenchTrie()
	assert.NoError(t, tree.Insert("café.example", 99))

	var nilTree *trie.DomainTrie[int]
	assert.Nil(t, nilTree.Search("example.com"))

	// Invalid inputs must return nil even when dotWildcard/wildcard exist.
	for _, invalid := range []string{
		"",
		".",
		".example.net",
		"bad..example.net",
		"example.net.",
		" example.com",
		"example.com ",
		"\texample.com",
		"example.com\n",
		"\u00a0example.com",
		"example.com\u00a0",
	} {
		assert.Nil(t, tree.Search(invalid), "expected nil for %q", invalid)
	}

	// Case folding (ASCII & Unicode) and wildcard priority.
	assert.Equal(t, 1, tree.Search("EXAMPLE.COM").Data())
	assert.Equal(t, 2, tree.Search("A.Example.COM").Data())
	assert.Equal(t, 3, tree.Search("SUB.BAR.EXAMPLE.COM").Data())
	assert.Equal(t, 4, tree.Search("foo.com").Data())
	assert.Equal(t, 4, tree.Search("A.B.FOO.COM").Data())
	assert.Equal(t, 5, tree.Search("a.b.example.net").Data())
	assert.Equal(t, 6, tree.Search("STUN.L.GOOGLE.COM").Data())
	assert.Equal(t, 7, tree.Search("global.stun.website.com").Data())
	assert.Equal(t, 8, tree.Search("LOCALHOST").Data())
	assert.Equal(t, 9, tree.Search("Mijia Cloud").Data())
	assert.Equal(t, 99, tree.Search("CAFÉ.EXAMPLE").Data())
	assert.Nil(t, tree.Search("notfound.example.org"))
}

func TestDomainTrieSearchZeroAllocs(t *testing.T) {
	tree := buildBenchTrie()
	for _, tc := range []struct {
		name   string
		domain string
		want   bool
	}{
		{"lower_hit", "sub.bar.example.com", true},
		{"lower_dotwildcard_hit", "a.b.foo.com", true},
		{"lower_miss", "www.missing-domain.org", false},
		{"upper_hit", "SUB.BAR.EXAMPLE.COM", true},
		{"upper_miss", "WWW.MISSING-DOMAIN.ORG", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(200, func() {
				got := tree.Search(tc.domain) != nil
				if got != tc.want {
					t.Fatalf("Search(%q) = %v, want %v", tc.domain, got, tc.want)
				}
			})
			assert.Equal(t, float64(0), allocs, "expected 0 allocs for %s", tc.name)
		})
	}
}

func BenchmarkDomainTrieSearch(b *testing.B) {
	tree := buildBenchTrie()
	b.Run("lower_hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if tree.Search("sub.bar.example.com") == nil {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("lower_miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if tree.Search("www.missing-domain.org") != nil {
				b.Fatal("expected miss")
			}
		}
	})
	b.Run("upper_hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if tree.Search("SUB.BAR.EXAMPLE.COM") == nil {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("upper_miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if tree.Search("WWW.MISSING-DOMAIN.ORG") != nil {
				b.Fatal("expected miss")
			}
		}
	})
}
