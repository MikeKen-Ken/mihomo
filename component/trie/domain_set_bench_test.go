package trie_test

import (
	"fmt"
	"testing"

	"github.com/metacubex/mihomo/component/trie"
)

func buildBenchDomainSet(tb testing.TB) *trie.DomainSet {
	tb.Helper()
	tree := trie.New[struct{}]()
	for i := 0; i < 200; i++ {
		if err := tree.Insert(fmt.Sprintf("api-%d.example.com", i), struct{}{}); err != nil {
			tb.Fatal(err)
		}
		if err := tree.Insert(fmt.Sprintf("+.svc-%d.example.net", i), struct{}{}); err != nil {
			tb.Fatal(err)
		}
	}
	for _, extra := range []string{
		"+.googleapis.com",
		"*.edge.apple.com",
		"exact.test.org",
		"Mijia Cloud",
	} {
		if err := tree.Insert(extra, struct{}{}); err != nil {
			tb.Fatal(err)
		}
	}
	return tree.NewDomainSet()
}

func BenchmarkDomainSetHasWithMatch(b *testing.B) {
	set := buildBenchDomainSet(b)

	b.Run("HitExactLower", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.HasWithMatch("api-199.example.com"); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("HitSuffixMixed", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.HasWithMatch("Play-FE.GoogleAPIs.COM"); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("HitWildcard", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.HasWithMatch("node1.Edge.Apple.COM"); !ok {
				b.Fatal("expected match")
			}
		}
	})

	b.Run("Miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.HasWithMatch("unknown.sub.portal.org"); ok {
				b.Fatal("expected miss")
			}
		}
	})
}

func TestDomainSetHasWithMatchParity(t *testing.T) {
	tree := trie.New[struct{}]()
	entries := []string{
		"baidu.com",
		"www.google.com",
		".qq.com",
		"+.cn",
		"+.googleapis.com",
		"*.apple.com",
		"*.*.qq.com",
		"*.*.*.*.*.deep.example",
		"dead.*.a.example.com",
		"test.*.baidu.com",
		"Mijia Cloud",
		"bücher.example",
	}
	for _, entry := range entries {
		if err := tree.Insert(entry, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	set := tree.NewDomainSet()

	cases := []struct {
		key         string
		wantMatched bool
		wantPattern string
	}{
		{"", false, ""},
		{"baidu.com", true, "baidu.com"},
		{"BAIDU.COM", true, "BAIDU.COM"},
		{"www.baidu.com", false, ""},
		{"www.qq.com", true, "+.qq.com"},
		{"WWW.QQ.COM", true, "+.QQ.COM"},
		{"qq.com", false, ""},
		{"cn", true, "cn"},
		{"sub.test.cn", true, "+.cn"},
		{"play-fe.GoogleAPIs.com", true, "+.GoogleAPIs.com"},
		{"foo.apple.com", true, "+.apple.com"},
		{"a.b.qq.com", true, "+.qq.com"},
		{"a.b.c.d.e.deep.example", true, "+.b.c.d.e.deep.example"},
		{"A.B.C.D.E.DEEP.EXAMPLE", true, "+.B.C.D.E.DEEP.EXAMPLE"},
		{"dead.x.a.example.com", true, "dead.x.a.example.com"},
		{"test.x.baidu.com", true, "test.x.baidu.com"},
		{"Mijia Cloud", true, "Mijia Cloud"},
		{"BÜCHER.EXAMPLE", true, "BÜCHER.EXAMPLE"},
		{"not-found.example.org", false, ""},
	}

	for _, tc := range cases {
		matched, pattern := set.HasWithMatch(tc.key)
		if matched != tc.wantMatched || pattern != tc.wantPattern {
			t.Fatalf("HasWithMatch(%q) = (%v, %q), want (%v, %q)", tc.key, matched, pattern, tc.wantMatched, tc.wantPattern)
		}
	}
}

func BenchmarkDomainSetBuild(b *testing.B) {
	tree := trie.New[struct{}]()
	for i := 0; i < 2500; i++ {
		_ = tree.Insert(fmt.Sprintf("api-%d.sub.example.com", i), struct{}{})
		_ = tree.Insert(fmt.Sprintf("+.svc-%d.example.net", i), struct{}{})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		set := tree.NewDomainSet()
		if set == nil {
			b.Fatal("nil DomainSet")
		}
	}
}
