package sniffer

import (
	"bytes"
	"errors"
	"fmt"
	"net/netip"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/sniffer"
)

var (
	// refer to https://pkg.go.dev/net/http@master#pkg-constants
	methods          = [...]string{"get", "post", "head", "put", "delete", "options", "connect", "patch", "trace"}
	errNotHTTPMethod = errors.New("not an HTTP method")
)

type version byte

const (
	HTTP1 version = iota
	HTTP2
)

type HTTPSniffer struct {
	*BaseSniffer
	version version
	host    string
}

var _ sniffer.Sniffer = (*HTTPSniffer)(nil)

func NewHTTPSniffer(snifferConfig SnifferConfig) (*HTTPSniffer, error) {
	ports := snifferConfig.Ports
	if len(ports) == 0 {
		ports = utils.IntRanges[uint16]{utils.NewRange[uint16](80, 80)}
	}
	return &HTTPSniffer{
		BaseSniffer: NewBaseSniffer(ports, C.TCP),
	}, nil
}

func (http *HTTPSniffer) Protocol() string {
	switch http.version {
	case HTTP1:
		return "http1"
	case HTTP2:
		return "http2"
	default:
		return "unknown"
	}
}

func (http *HTTPSniffer) SupportNetwork() C.NetWork {
	return C.TCP
}

func (http *HTTPSniffer) SniffData(bytes []byte) (string, error) {
	return sniffHTTPDomain(bytes)
}

func equalFoldASCII(b []byte, lower string) bool {
	if len(b) < len(lower) {
		return false
	}
	for i := 0; i < len(lower); i++ {
		c := b[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func trimASCIISpace(b []byte) []byte {
	start := 0
	for start < len(b) {
		c := b[start]
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			break
		}
		start++
	}
	end := len(b)
	for end > start {
		c := b[end-1]
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			break
		}
		end--
	}
	return b[start:end]
}

func lowerASCIIBytesToString(b []byte) string {
	hasUpper := false
	for _, c := range b {
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return string(b)
	}
	out := make([]byte, len(b))
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		out[i] = c
	}
	return string(out)
}

func beginWithHTTPMethod(b []byte) error {
	for _, m := range &methods {
		if len(b) >= len(m) && equalFoldASCII(b, m) {
			return nil
		}

		if len(b) < len(m) {
			return ErrNoClue
		}
	}
	return errNotHTTPMethod
}

func sniffHTTPDomain(b []byte) (string, error) {
	if err := beginWithHTTPMethod(b); err != nil {
		return "", err
	}

	nl := bytes.IndexByte(b, '\n')
	if nl < 0 {
		return "", ErrNoClue
	}
	rest := b[nl+1:]
	for len(rest) > 0 {
		nextNL := bytes.IndexByte(rest, '\n')
		var line []byte
		if nextNL >= 0 {
			line = rest[:nextNL]
			rest = rest[nextNL+1:]
		} else {
			line = rest
			rest = nil
		}
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			break
		}
		colon := bytes.IndexByte(line, ':')
		if colon != 4 || !equalFoldASCII(line[:4], "host") {
			continue
		}
		return parseHTTPHostBytes(trimASCIISpace(line[5:]))
	}
	return "", ErrNoClue
}

func parseHTTPHostBytes(rawHost []byte) (string, error) {
	if len(rawHost) == 0 {
		return "", ErrNoClue
	}

	var hostBytes []byte
	if rawHost[0] == '[' {
		end := bytes.IndexByte(rawHost, ']')
		if end < 0 {
			return "", fmt.Errorf("missing ']' in address")
		}
		hostBytes = rawHost[1:end]
		if end+1 < len(rawHost) && rawHost[end+1] != ':' {
			return "", fmt.Errorf("invalid host header")
		}
	} else {
		firstColon := bytes.IndexByte(rawHost, ':')
		if firstColon >= 0 {
			if bytes.IndexByte(rawHost[firstColon+1:], ':') >= 0 {
				if _, err := netip.ParseAddr(string(rawHost)); err == nil {
					return "", fmt.Errorf("host is ip")
				}
				return "", fmt.Errorf("too many colons in address")
			}
			hostBytes = rawHost[:firstColon]
		} else {
			hostBytes = rawHost
		}
	}

	if len(hostBytes) == 0 {
		return "", ErrNoClue
	}
	host := lowerASCIIBytesToString(hostBytes)
	if _, err := netip.ParseAddr(host); err == nil {
		return "", fmt.Errorf("host is ip")
	}
	return host, nil
}

func SniffHTTP(b []byte) (*string, error) {
	host, err := sniffHTTPDomain(b)
	if err != nil {
		return nil, err
	}
	return &host, nil
}
