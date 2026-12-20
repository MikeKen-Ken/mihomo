package fakeip

import (
	C "github.com/metacubex/mihomo/constant"
)

const (
	UseFakeIP = "fake-ip"
	UseRealIP = "real-ip"
)

type Skipper struct {
	Rules     []C.Rule
	Host      []C.DomainMatcher
	Mode      C.FilterMode
	RawFilter []string
}

// ShouldSkipped return if domain should be skipped
func (p *Skipper) ShouldSkipped(domain string) bool {
	if len(p.Rules) > 0 {
		var metadata *C.Metadata
		for _, rule := range p.Rules {
			if dm, ok := rule.(C.DomainMatcher); ok {
				if dm.MatchDomain(domain) {
					return rule.Adapter() == UseRealIP
				}
				continue
			}
			if metadata == nil {
				metadata = &C.Metadata{Host: domain}
			}
			if matched, action := rule.Match(metadata, C.RuleMatchHelper{}); matched {
				return action == UseRealIP
			}
		}
		return false
	}

	should := p.shouldSkipped(domain)
	if p.Mode == C.FilterWhiteList {
		return !should
	}
	return should
}

func (p *Skipper) shouldSkipped(domain string) bool {
	for _, matcher := range p.Host {
		if matcher.MatchDomain(domain) {
			return true
		}
	}
	return false
}
