package memconservative

import (
	"testing"

	"github.com/metacubex/mihomo/component/geodata/router"
	"google.golang.org/protobuf/proto"
)

func TestLoadByBytes(t *testing.T) {
	geoipList := &router.GeoIPList{
		Entry: []*router.GeoIP{
			{
				CountryCode: "US",
				Cidr:        []*router.CIDR{{Ip: []byte{1, 1, 1, 0}, Prefix: 24}},
			},
			{
				CountryCode: "CN",
				Cidr:        []*router.CIDR{{Ip: []byte{114, 114, 114, 0}, Prefix: 24}},
			},
		},
	}
	ipBytes, err := proto.Marshal(geoipList)
	if err != nil {
		t.Fatalf("marshal geoip list: %v", err)
	}

	loader := newMemConservativeLoader()
	cidrs, err := loader.LoadIPByBytes(ipBytes, "cn")
	if err != nil {
		t.Fatalf("LoadIPByBytes(cn) failed: %v", err)
	}
	if len(cidrs) != 1 || cidrs[0].Prefix != 24 {
		t.Fatalf("unexpected cidrs: %+v", cidrs)
	}
	if _, err := loader.LoadIPByBytes(ipBytes, "jp"); err == nil {
		t.Fatalf("expected error for missing country code")
	}
	if _, err := loader.LoadIPByBytes([]byte("not-protobuf"), "cn"); err == nil {
		t.Fatalf("expected error for invalid geoip bytes")
	}

	geositeList := &router.GeoSiteList{
		Entry: []*router.GeoSite{
			{
				CountryCode: "CN",
				Domain: []*router.Domain{
					{Type: router.Domain_Domain, Value: "baidu.com"},
				},
			},
		},
	}
	siteBytes, err := proto.Marshal(geositeList)
	if err != nil {
		t.Fatalf("marshal geosite list: %v", err)
	}

	domains, err := loader.LoadSiteByBytes(siteBytes, "cn")
	if err != nil {
		t.Fatalf("LoadSiteByBytes(cn) failed: %v", err)
	}
	if len(domains) != 1 || domains[0].Value != "baidu.com" {
		t.Fatalf("unexpected domains: %+v", domains)
	}
	if _, err := loader.LoadSiteByBytes(siteBytes, "missing"); err == nil {
		t.Fatalf("expected error for missing geosite list")
	}
	if _, err := loader.LoadSiteByBytes([]byte("not-protobuf"), "cn"); err == nil {
		t.Fatalf("expected error for invalid geosite bytes")
	}
}
