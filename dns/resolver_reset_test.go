package dns

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/trie"
	D "github.com/miekg/dns"
)

type resetCountingDNSClient struct {
	addr   string
	resets atomic.Int32
}

func (c *resetCountingDNSClient) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	return &D.Msg{}, nil
}

func (c *resetCountingDNSClient) Address() string { return c.addr }

func (c *resetCountingDNSClient) ResetConnection() {
	c.resets.Add(1)
}

type nonComparableResetDNSClient struct {
	tags   []string // slice makes struct value non-comparable in Go
	resets *atomic.Int32
}

func (c nonComparableResetDNSClient) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	return &D.Msg{}, nil
}

func (c nonComparableResetDNSClient) Address() string { return "non-comparable://dns" }

func (c nonComparableResetDNSClient) ResetConnection() {
	c.resets.Add(1)
}

type stubDomainMatcher struct {
	match bool
}

func (m stubDomainMatcher) MatchDomain(string) bool {
	return m.match
}

func TestResolverResetConnectionForgetsInFlightQuery(t *testing.T) {
	resolver := &Resolver{}
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	first := resolver.group.DoChan("example.test.", func() (*D.Msg, error) {
		close(started)
		<-release
		return &D.Msg{}, nil
	})
	<-started

	resolver.ResetConnection()

	want := &D.Msg{}
	second := resolver.group.DoChan("example.test.", func() (*D.Msg, error) {
		return want, nil
	})
	select {
	case result := <-second:
		if result.Err != nil {
			t.Fatalf("new query failed after reset: %v", result.Err)
		}
		if result.Val != want {
			t.Fatal("new query joined the stale in-flight call")
		}
		if result.Shared {
			t.Fatal("new query was incorrectly marked as shared")
		}
	case <-time.After(time.Second):
		t.Fatal("new query remained blocked after reset")
	}

	unblock()
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("original query did not finish after release")
	}
}

func TestResolverResetConnectionDomainTriePolicyAndDeduplication(t *testing.T) {
	mainOnly := &resetCountingDNSClient{addr: "main-only"}
	fallbackOnly := &resetCountingDNSClient{addr: "fallback-only"}
	defaultOnly := &resetCountingDNSClient{addr: "default-only"}
	trieOnly := &resetCountingDNSClient{addr: "trie-only"}
	trieSecondOnly := &resetCountingDNSClient{addr: "trie-second-only"}
	sharedAcrossTrieAndMain := &resetCountingDNSClient{addr: "shared-trie-main"}
	sharedAcrossTrieAndFallback := &resetCountingDNSClient{addr: "shared-trie-fallback"}
	sharedAcrossTrieAndDefault := &resetCountingDNSClient{addr: "shared-trie-default"}

	domainTrie := trie.New[[]dnsClient]()
	if err := domainTrie.Insert("+.cn", []dnsClient{
		trieOnly,
		sharedAcrossTrieAndMain,
		sharedAcrossTrieAndFallback,
	}); err != nil {
		t.Fatalf("insert +.cn failed: %v", err)
	}
	if err := domainTrie.Insert("+.edu.cn", []dnsClient{
		trieSecondOnly,
		sharedAcrossTrieAndMain,
		sharedAcrossTrieAndDefault,
	}); err != nil {
		t.Fatalf("insert +.edu.cn failed: %v", err)
	}
	domainTrie.Optimize()

	r := &Resolver{
		main:     []dnsClient{mainOnly, sharedAcrossTrieAndMain},
		fallback: []dnsClient{fallbackOnly, sharedAcrossTrieAndFallback},
		policy:   []dnsPolicy{domainTriePolicy{domainTrie}},
		defaultResolver: &Resolver{
			main: []dnsClient{defaultOnly, sharedAcrossTrieAndDefault},
		},
	}

	r.ResetConnection()

	for _, tc := range []struct {
		name   string
		client *resetCountingDNSClient
	}{
		{"mainOnly", mainOnly},
		{"fallbackOnly", fallbackOnly},
		{"defaultOnly", defaultOnly},
		{"trieOnly", trieOnly},
		{"trieSecondOnly", trieSecondOnly},
		{"sharedAcrossTrieAndMain", sharedAcrossTrieAndMain},
		{"sharedAcrossTrieAndFallback", sharedAcrossTrieAndFallback},
		{"sharedAcrossTrieAndDefault", sharedAcrossTrieAndDefault},
	} {
		if got := tc.client.resets.Load(); got != 1 {
			t.Fatalf("%s reset count = %d, want 1", tc.name, got)
		}
	}
}

func TestResolverResetConnectionDomainMatcherPolicyAndDeduplication(t *testing.T) {
	matcherOnly := &resetCountingDNSClient{addr: "matcher-only"}
	trieOnly := &resetCountingDNSClient{addr: "trie-only"}
	sharedAll := &resetCountingDNSClient{addr: "shared-all"}

	domainTrie := trie.New[[]dnsClient]()
	if err := domainTrie.Insert("+.cn", []dnsClient{trieOnly, sharedAll}); err != nil {
		t.Fatalf("insert +.cn failed: %v", err)
	}
	domainTrie.Optimize()

	r := &Resolver{
		main:     []dnsClient{sharedAll},
		fallback: []dnsClient{sharedAll},
		policy: []dnsPolicy{
			domainTriePolicy{domainTrie},
			domainMatcherPolicy{
				matcher:    stubDomainMatcher{match: true},
				dnsClients: []dnsClient{matcherOnly, sharedAll},
			},
		},
		defaultResolver: &Resolver{
			main: []dnsClient{sharedAll},
		},
	}

	r.ResetConnection()

	if got := matcherOnly.resets.Load(); got != 1 {
		t.Fatalf("matcherOnly reset count = %d, want 1", got)
	}
	if got := trieOnly.resets.Load(); got != 1 {
		t.Fatalf("trieOnly reset count = %d, want 1", got)
	}
	if got := sharedAll.resets.Load(); got != 1 {
		t.Fatalf("sharedAll reset count = %d, want 1", got)
	}
}

func TestResolverResetConnectionNilAndNonComparableSafety(t *testing.T) {
	var nilResolver *Resolver
	nilResolver.ResetConnection()

	var emptyResolvers Resolvers
	emptyResolvers.ResetConnection()

	var nonCompResets atomic.Int32
	nonComp := nonComparableResetDNSClient{
		tags:   []string{"direct"},
		resets: &nonCompResets,
	}

	r := &Resolver{
		main:     []dnsClient{nil, nonComp},
		fallback: []dnsClient{nil},
		policy: []dnsPolicy{
			nil,
			domainTriePolicy{nil},
			domainMatcherPolicy{
				matcher:    stubDomainMatcher{match: false},
				dnsClients: []dnsClient{nil, nonComp},
			},
		},
	}

	r.ResetConnection()

	if got := nonCompResets.Load(); got != 2 {
		t.Fatalf("non-comparable client reset count = %d, want 2", got)
	}
}

func TestResolversResetConnectionDeduplicatesDirectFollowPolicy(t *testing.T) {
	mainClient := &resetCountingDNSClient{addr: "main"}
	policyDirectOnly := &resetCountingDNSClient{addr: "policy-direct-only"}
	sharedMainAndPolicy := &resetCountingDNSClient{addr: "shared-main-policy"}
	sharedMainAndProxy := &resetCountingDNSClient{addr: "shared-main-proxy"}
	proxyPolicyOnly := &resetCountingDNSClient{addr: "proxy-policy-only"}
	directMainOnly := &resetCountingDNSClient{addr: "direct-main-only"}
	defaultClient := &resetCountingDNSClient{addr: "default"}

	mainTrie := trie.New[[]dnsClient]()
	if err := mainTrie.Insert("+.cn", []dnsClient{policyDirectOnly, sharedMainAndPolicy}); err != nil {
		t.Fatalf("insert +.cn failed: %v", err)
	}
	mainTrie.Optimize()
	sharedPolicy := []dnsPolicy{domainTriePolicy{mainTrie}}

	proxyTrie := trie.New[[]dnsClient]()
	if err := proxyTrie.Insert("+.example", []dnsClient{proxyPolicyOnly, sharedMainAndProxy}); err != nil {
		t.Fatalf("insert +.example failed: %v", err)
	}
	proxyTrie.Optimize()

	rs := Resolvers{
		Resolver: &Resolver{
			main:   []dnsClient{mainClient, sharedMainAndPolicy, sharedMainAndProxy},
			policy: sharedPolicy,
			defaultResolver: &Resolver{
				main: []dnsClient{defaultClient},
			},
		},
		ProxyResolver: &Resolver{
			main:   []dnsClient{sharedMainAndProxy},
			policy: []dnsPolicy{domainTriePolicy{proxyTrie}},
		},
		DirectResolver: &Resolver{
			main:   []dnsClient{directMainOnly},
			policy: sharedPolicy, // mirrors config.DirectFollowPolicy = true
		},
	}

	rs.ResetConnection()

	for _, tc := range []struct {
		name   string
		client *resetCountingDNSClient
	}{
		{"mainClient", mainClient},
		{"policyDirectOnly", policyDirectOnly},
		{"sharedMainAndPolicy", sharedMainAndPolicy},
		{"sharedMainAndProxy", sharedMainAndProxy},
		{"proxyPolicyOnly", proxyPolicyOnly},
		{"directMainOnly", directMainOnly},
		{"defaultClient", defaultClient},
	} {
		if got := tc.client.resets.Load(); got != 1 {
			t.Fatalf("%s reset count = %d, want 1", tc.name, got)
		}
	}
}
