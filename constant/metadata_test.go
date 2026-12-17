package constant

import (
	"net/netip"
	"testing"
)

func TestMetadataLowerCaching(t *testing.T) {
	m := &Metadata{Host: "Api.Example.COM"}
	if got := m.RuleHostLower(); got != "api.example.com" {
		t.Fatalf("RuleHostLower = %q, want api.example.com", got)
	}
	if got := m.HostLower(); got != "api.example.com" {
		t.Fatalf("HostLower = %q, want api.example.com", got)
	}

	// Mutating Host invalidates both caches.
	m.Host = "Next.EXAMPLE.org"
	if got := m.RuleHostLower(); got != "next.example.org" {
		t.Fatalf("RuleHostLower after Host mutation = %q, want next.example.org", got)
	}
	if got := m.HostLower(); got != "next.example.org" {
		t.Fatalf("HostLower after Host mutation = %q, want next.example.org", got)
	}

	// Setting SniffHost overrides RuleHostLower without changing HostLower.
	m.SniffHost = "Sniffed.GOOGLE.com"
	if got := m.RuleHostLower(); got != "sniffed.google.com" {
		t.Fatalf("RuleHostLower with SniffHost = %q, want sniffed.google.com", got)
	}
	if got := m.HostLower(); got != "next.example.org" {
		t.Fatalf("HostLower with SniffHost = %q, want next.example.org", got)
	}

	// Unicode fallback preserves non-ASCII case folding.
	m.SniffHost = "BÜCHER.Example"
	if got := m.RuleHostLower(); got != "bücher.example" {
		t.Fatalf("RuleHostLower unicode = %q, want bücher.example", got)
	}

	// Clone and Pure preserve valid behavior independently.
	cloned := m.Clone()
	cloned.SniffHost = "Cloned.TEST"
	if got := cloned.RuleHostLower(); got != "cloned.test" {
		t.Fatalf("cloned.RuleHostLower = %q, want cloned.test", got)
	}
	if got := m.RuleHostLower(); got != "bücher.example" {
		t.Fatalf("original.RuleHostLower mutated via clone = %q", got)
	}

	// Pure() under DNSMapping / DNSHosts clears Host, so HostLower() must return ""
	// while RuleHostLower() returns lower-cased SniffHost (or "" when SniffHost is empty).
	for _, mode := range []DNSMode{DNSMapping, DNSHosts} {
		orig := &Metadata{
			Host:      "Cached.Host.COM",
			SniffHost: "Sniffed.Host.COM",
			DstIP:     netip.MustParseAddr("1.2.3.4"),
			DNSMode:   mode,
		}
		_ = orig.HostLower()
		_ = orig.RuleHostLower()

		pure := orig.Pure()
		if got := pure.HostLower(); got != "" {
			t.Fatalf("mode=%v pure.HostLower() = %q, want empty", mode, got)
		}
		if got := pure.RuleHostLower(); got != "sniffed.host.com" {
			t.Fatalf("mode=%v pure.RuleHostLower() = %q, want sniffed.host.com", mode, got)
		}
		pure.SniffHost = ""
		if got := pure.RuleHostLower(); got != "" {
			t.Fatalf("mode=%v pure.RuleHostLower() without SniffHost = %q, want empty", mode, got)
		}
	}
}
