package cidr

import (
	"bytes"
	"fmt"
	"net/netip"
	"testing"
)

func TestIpv4(t *testing.T) {
	tests := []struct {
		name     string
		ipCidr   string
		ip       string
		expected bool
	}{
		{
			name:     "Test Case 1",
			ipCidr:   "149.154.160.0/20",
			ip:       "149.154.160.0",
			expected: true,
		},
		{
			name:     "Test Case 2",
			ipCidr:   "192.168.0.0/16",
			ip:       "10.0.0.1",
			expected: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			set := &IpCidrSet{}
			set.AddIpCidrForString(test.ipCidr)

			result := set.IsContainForString(test.ip)
			if result != test.expected {
				t.Errorf("Expected result: %v, got: %v", test.expected, result)
			}
		})
	}
}

func TestIpv6(t *testing.T) {
	tests := []struct {
		name     string
		ipCidr   string
		ip       string
		expected bool
	}{
		{
			name:     "Test Case 1",
			ipCidr:   "2409:8000::/20",
			ip:       "2409:8087:1e03:21::27",
			expected: true,
		},
		{
			name:     "Test Case 2",
			ipCidr:   "240e::/16",
			ip:       "240e:964:ea02:100:1800::71",
			expected: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			set := &IpCidrSet{}
			set.AddIpCidrForString(test.ipCidr)

			result := set.IsContainForString(test.ip)
			if result != test.expected {
				t.Errorf("Expected result: %v, got: %v", test.expected, result)
			}
		})
	}
}

func TestMerge(t *testing.T) {
	tests := []struct {
		name        string
		ipCidr1     string
		ipCidr2     string
		ipCidr3     string
		expectedLen int
	}{
		{
			name:        "Test Case 1",
			ipCidr1:     "2409:8000::/20",
			ipCidr2:     "2409:8000::/21",
			ipCidr3:     "2409:8000::/48",
			expectedLen: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			set := &IpCidrSet{}
			set.AddIpCidrForString(test.ipCidr1)
			set.AddIpCidrForString(test.ipCidr2)
			set.Merge()

			rangesLen := len(set.rr)

			if rangesLen != test.expectedLen {
				t.Errorf("Expected len: %v, got: %v", test.expectedLen, rangesLen)
			}
		})
	}
}

func TestIpCidrSetIsContainWithPrefixAndBinRoundTrip(t *testing.T) {
	set := NewIpCidrSet()
	cidrs := []string{
		"10.0.0.0/24",
		"10.0.1.0/24", // merges with 10.0.0.0/24 into 10.0.0.0/23
		"10.0.2.0/24", // merges into non-single-prefix range 10.0.0.0 - 10.0.2.255
		"192.168.10.0/24",
		"2001:db8::/32",
	}
	for _, c := range cidrs {
		if err := set.AddIpCidrForString(c); err != nil {
			t.Fatalf("add %s: %v", c, err)
		}
	}
	if err := set.Merge(); err != nil {
		t.Fatalf("merge: %v", err)
	}

	var buf bytes.Buffer
	if err := set.WriteBin(&buf); err != nil {
		t.Fatalf("WriteBin: %v", err)
	}
	restored, err := ReadIpCidrSet(&buf)
	if err != nil {
		t.Fatalf("ReadIpCidrSet: %v", err)
	}

	cases := []struct {
		ip   string
		want bool
	}{
		{"10.0.0.1", true},
		{"10.0.1.254", true},
		{"10.0.2.42", true},
		{"10.0.3.1", false},
		{"192.168.10.0", true},
		{"192.168.10.255", true},
		{"192.168.11.1", false},
		{"2001:db8::1", true},
		{"2001:db9::1", false},
	}

	for _, tc := range cases {
		addr := netip.MustParseAddr(tc.ip)
		got1, p1 := set.IsContainWithPrefix(addr)
		got2, p2 := restored.IsContainWithPrefix(addr)
		if got1 != tc.want || got2 != tc.want {
			t.Fatalf("IsContainWithPrefix(%s) = (%v, %v), want %v", tc.ip, got1, got2, tc.want)
		}
		if tc.want {
			if !p1.IsValid() || !p1.Contains(addr) || !p2.IsValid() || !p2.Contains(addr) {
				t.Fatalf("invalid matching prefix for %s: p1=%v p2=%v", tc.ip, p1, p2)
			}
			if p1 != p2 {
				t.Fatalf("prefix mismatch after round-trip for %s: p1=%v p2=%v", tc.ip, p1, p2)
			}
		}
	}
}

func BenchmarkIpCidrSetIsContainWithPrefix5k(b *testing.B) {
	set := NewIpCidrSet()
	for i := 0; i < 5000; i++ {
		if err := set.AddIpCidrForString(fmt.Sprintf("10.%d.%d.0/24", (i*2)/256, (i*2)%256)); err != nil {
			b.Fatal(err)
		}
	}
	if err := set.Merge(); err != nil {
		b.Fatal(err)
	}
	mid := netip.MustParseAddr(fmt.Sprintf("10.%d.%d.42", (2500*2)/256, (2500*2)%256))
	tail := netip.MustParseAddr(fmt.Sprintf("10.%d.%d.42", (4999*2)/256, (4999*2)%256))
	miss := netip.MustParseAddr("192.0.2.1")

	b.Run("MidHit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.IsContainWithPrefix(mid); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("TailHit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.IsContainWithPrefix(tail); !ok {
				b.Fatal("expected hit")
			}
		}
	})
	b.Run("Miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if ok, _ := set.IsContainWithPrefix(miss); ok {
				b.Fatal("expected miss")
			}
		}
	})
}
