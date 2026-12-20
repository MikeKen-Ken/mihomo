package resolver

import (
	"net/netip"
	"testing"

	"github.com/metacubex/mihomo/component/trie"
)

func TestHostsSearchNilAndEmptyShortCircuit(t *testing.T) {
	prevUse := UseSystemHosts
	prevDisable := DisableSystemHosts
	UseSystemHosts = false
	DisableSystemHosts = true
	t.Cleanup(func() {
		UseSystemHosts = prevUse
		DisableSystemHosts = prevDisable
	})

	var nilTrie Hosts
	if v, ok := nilTrie.Search("example.com", false); v != nil || ok {
		t.Fatalf("nil trie Search returned (%v, %v), want (nil, false)", v, ok)
	}

	empty := NewHosts(trie.New[HostValue]())
	if v, ok := empty.Search("example.com", true); v != nil || ok {
		t.Fatalf("empty trie Search returned (%v, %v), want (nil, false)", v, ok)
	}

	tree := trie.New[HostValue]()
	ip := netip.MustParseAddr("127.0.0.1")
	hv, err := NewHostValueByIPs([]netip.Addr{ip})
	if err != nil {
		t.Fatal(err)
	}
	if err := tree.Insert("local.test", hv); err != nil {
		t.Fatal(err)
	}
	nonEmpty := NewHosts(tree)
	got, ok := nonEmpty.Search("LOCAL.TEST", false)
	if !ok || got == nil || len(got.IPs) != 1 || got.IPs[0] != ip {
		t.Fatalf("non-empty Search returned (%v, %v), want %v", got, ok, ip)
	}
}
