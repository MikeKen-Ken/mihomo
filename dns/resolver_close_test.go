package dns

import (
	"context"
	"io"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/trie"
	D "github.com/miekg/dns"
)

type closableMockDNSClient struct {
	addr       string
	closeCalls atomic.Int32
}

func (c *closableMockDNSClient) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	return nil, nil
}
func (c *closableMockDNSClient) Address() string  { return c.addr }
func (c *closableMockDNSClient) ResetConnection() {}
func (c *closableMockDNSClient) Close() error {
	c.closeCalls.Add(1)
	return nil
}

type resettableMockDNSClient struct {
	closableMockDNSClient
	resetCalls atomic.Int32
}

func (c *resettableMockDNSClient) ResetConnection() {
	c.resetCalls.Add(1)
}

func TestResolversResetConnectionResetsAllSubResolvers(t *testing.T) {
	mainClient := &resettableMockDNSClient{closableMockDNSClient: closableMockDNSClient{addr: "main"}}
	proxyClient := &resettableMockDNSClient{closableMockDNSClient: closableMockDNSClient{addr: "proxy"}}
	directClient := &resettableMockDNSClient{closableMockDNSClient: closableMockDNSClient{addr: "direct"}}

	rs := Resolvers{
		Resolver:       &Resolver{main: []dnsClient{mainClient}},
		ProxyResolver:  &Resolver{main: []dnsClient{proxyClient}},
		DirectResolver: &Resolver{main: []dnsClient{directClient}},
	}
	rs.ResetConnection()

	for name, cl := range map[string]*resettableMockDNSClient{
		"main":   mainClient,
		"proxy":  proxyClient,
		"direct": directClient,
	} {
		if got := cl.resetCalls.Load(); got != 1 {
			t.Fatalf("expected %s client ResetConnection once, got %d", name, got)
		}
	}
}

func TestResolversCloseDeduplicatesAndClosesClients(t *testing.T) {
	sharedClient := &closableMockDNSClient{addr: "shared"}
	fallbackClient := &closableMockDNSClient{addr: "fallback"}
	policyClient := &closableMockDNSClient{addr: "policy"}
	defaultClient := &closableMockDNSClient{addr: "default"}
	proxyClient := &closableMockDNSClient{addr: "proxy"}
	directClient := &closableMockDNSClient{addr: "direct"}

	tr := trie.New[[]dnsClient]()
	_ = tr.Insert("example.com", []dnsClient{policyClient, sharedClient})
	tr.Optimize()

	rs := Resolvers{
		Resolver: &Resolver{
			main:     []dnsClient{sharedClient},
			fallback: []dnsClient{fallbackClient, sharedClient},
			policy:   []dnsPolicy{domainTriePolicy{tr}},
			cache:    lru.New(lru.WithSize[string, *D.Msg](16)),
			defaultResolver: &Resolver{
				main:  []dnsClient{defaultClient},
				cache: lru.New(lru.WithSize[string, *D.Msg](16)),
			},
		},
		ProxyResolver: &Resolver{
			main:  []dnsClient{proxyClient, sharedClient},
			cache: lru.New(lru.WithSize[string, *D.Msg](16)),
		},
		DirectResolver: &Resolver{
			main:  []dnsClient{directClient},
			cache: lru.New(lru.WithSize[string, *D.Msg](16)),
		},
	}

	closer, ok := any(rs).(io.Closer)
	if !ok {
		t.Fatal("expected Resolvers to implement io.Closer")
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("Resolvers.Close failed: %v", err)
	}

	for name, cl := range map[string]*closableMockDNSClient{
		"shared":   sharedClient,
		"fallback": fallbackClient,
		"policy":   policyClient,
		"default":  defaultClient,
		"proxy":    proxyClient,
		"direct":   directClient,
	} {
		if got := cl.closeCalls.Load(); got != 1 {
			t.Fatalf("expected %s client closed once, got %d", name, got)
		}
	}
}

func TestResolverCloseWithWrappedDisableTypesAndECSClients(t *testing.T) {
	inner1 := &closableMockDNSClient{addr: "wrapped-1"}
	inner2 := &closableMockDNSClient{addr: "wrapped-2"}

	wrapped1 := warpClientWithDisableTypes(
		warpClientWithEdns0Subnet(inner1, map[string]string{"ecs": "1.2.3.0/24"}),
		map[string]string{"disable-ipv6": "true"},
	)
	wrapped2 := warpClientWithDisableTypes(inner2, map[string]string{"disable-qtype-65": "true"})

	rs := Resolvers{
		Resolver: &Resolver{
			main: []dnsClient{wrapped1, wrapped2},
		},
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("Resolvers.Close panicked or failed on wrapped clients: %v", err)
	}
	if inner1.closeCalls.Load() != 1 || inner2.closeCalls.Load() != 1 {
		t.Fatalf("expected wrapped inner clients closed once, got %d and %d", inner1.closeCalls.Load(), inner2.closeCalls.Load())
	}
}
