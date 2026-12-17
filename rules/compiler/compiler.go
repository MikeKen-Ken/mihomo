package compiler

import (
	"strings"

	C "github.com/metacubex/mihomo/constant"
)

const (
	minCompiledRunLen = 4
	minACKeywordCount = 4
)

type ruleHitTracker interface {
	Hit()
}

type stepKind uint8

const (
	stepRaw stepKind = iota
	stepDomainRun
)

type step struct {
	kind stepKind
	raw  C.Rule
	run  *domainRun
}

type domainRun struct {
	rules         []C.Rule
	exact         map[string]int
	suffix        map[string]int
	smallKeywords []keywordEntry
	ac            *acAutomaton
}

// Plan is an order-preserving compiled representation of a rule slice.
type Plan struct {
	steps []step
}

func isCompilableDomainRule(r C.Rule) bool {
	if r == nil || r.Payload() == "" {
		return false
	}
	switch r.RuleType() {
	case C.Domain, C.DomainSuffix, C.DomainKeyword:
		return true
	default:
		return false
	}
}

// Compile compiles contiguous side-effect-free domain rules into indexed lookup
// runs while strictly preserving original rule evaluation order and semantics.
func Compile(rules []C.Rule) *Plan {
	if len(rules) == 0 {
		return &Plan{}
	}

	steps := make([]step, 0, len(rules))
	i := 0
	for i < len(rules) {
		if !isCompilableDomainRule(rules[i]) {
			steps = append(steps, step{kind: stepRaw, raw: rules[i]})
			i++
			continue
		}

		// Collect a maximal run without duplicate DOMAIN / DOMAIN-SUFFIX payloads
		// so every rule index inside a run has a unique key in exact/suffix maps.
		runStart := i
		seenExact := make(map[string]struct{})
		seenSuffix := make(map[string]struct{})
		for i < len(rules) && isCompilableDomainRule(rules[i]) {
			r := rules[i]
			payload := strings.ToLower(r.Payload())
			duplicate := false
			switch r.RuleType() {
			case C.Domain:
				if _, ok := seenExact[payload]; ok {
					duplicate = true
				} else {
					seenExact[payload] = struct{}{}
				}
			case C.DomainSuffix:
				if _, ok := seenSuffix[payload]; ok {
					duplicate = true
				} else {
					seenSuffix[payload] = struct{}{}
				}
			}
			if duplicate {
				break
			}
			i++
		}

		runRules := rules[runStart:i]
		if len(runRules) < minCompiledRunLen {
			for _, r := range runRules {
				steps = append(steps, step{kind: stepRaw, raw: r})
			}
			continue
		}

		steps = append(steps, step{
			kind: stepDomainRun,
			run:  buildDomainRun(runRules),
		})
	}

	return &Plan{steps: steps}
}

func buildDomainRun(rules []C.Rule) *domainRun {
	dr := &domainRun{rules: rules}
	var keywords []keywordEntry

	for idx, r := range rules {
		payload := strings.ToLower(r.Payload())
		switch r.RuleType() {
		case C.Domain:
			if dr.exact == nil {
				dr.exact = make(map[string]int)
			}
			dr.exact[payload] = idx
		case C.DomainSuffix:
			if dr.suffix == nil {
				dr.suffix = make(map[string]int)
			}
			dr.suffix[payload] = idx
		case C.DomainKeyword:
			keywords = append(keywords, keywordEntry{keyword: payload, idx: idx})
		}
	}

	if len(keywords) >= minACKeywordCount {
		dr.ac = newACAutomaton(keywords)
	}
	if dr.ac == nil && len(keywords) > 0 {
		dr.smallKeywords = keywords
	}
	return dr
}

func (dr *domainRun) firstMatch(domain string) int {
	if domain == "" {
		return len(dr.rules)
	}
	bestIdx := len(dr.rules)

	if len(dr.exact) > 0 {
		if idx, ok := dr.exact[domain]; ok && idx < bestIdx {
			bestIdx = idx
			if bestIdx == 0 {
				return 0
			}
		}
	}

	if len(dr.suffix) > 0 {
		if idx, ok := dr.suffix[domain]; ok && idx < bestIdx {
			bestIdx = idx
			if bestIdx == 0 {
				return 0
			}
		}
		rem := domain
		for {
			dot := strings.IndexByte(rem, '.')
			if dot < 0 {
				break
			}
			rem = rem[dot+1:]
			if rem == "" {
				break
			}
			if idx, ok := dr.suffix[rem]; ok && idx < bestIdx {
				bestIdx = idx
				if bestIdx == 0 {
					return 0
				}
			}
		}
	}

	if dr.ac != nil {
		if idx := dr.ac.findMin(domain); idx != -1 && idx < bestIdx {
			bestIdx = idx
		}
	} else {
		for _, kw := range dr.smallKeywords {
			if kw.idx >= bestIdx {
				break
			}
			if strings.Contains(domain, kw.keyword) {
				bestIdx = kw.idx
				break
			}
		}
	}

	return bestIdx
}

// MatchFirst returns the first matching rule in the compiled plan.
func (p *Plan) MatchFirst(metadata *C.Metadata, helper C.RuleMatchHelper) (C.Rule, bool) {
	return p.matchWith(metadata, helper, nil)
}

// Match evaluates rules in order and delegates final adapter acceptance (such as
// proxy lookup, PASS traversal, and UDP support checks) to accept.
// For top-level RuleWrapper rules inside compiled runs, IsDisabled() and Hit()/HitAt()
// are preserved; MissCount()/MissAt() on bypassed rules are intentionally omitted.
func (p *Plan) Match(metadata *C.Metadata, helper C.RuleMatchHelper, accept func(rule C.Rule, adapter string) bool) (C.Rule, bool) {
	return p.matchWith(metadata, helper, accept)
}

func (p *Plan) matchWith(metadata *C.Metadata, helper C.RuleMatchHelper, accept func(rule C.Rule, adapter string) bool) (C.Rule, bool) {
	if p == nil {
		return nil, false
	}
	for i := range p.steps {
		st := &p.steps[i]
		if st.kind == stepRaw {
			if matched, ada := st.raw.Match(metadata, helper); matched && (accept == nil || accept(st.raw, ada)) {
				return st.raw, true
			}
			continue
		}

		domain := metadata.RuleHostLower()
		if domain == "" {
			continue
		}
		run := st.run
		idx := run.firstMatch(domain)
		if idx >= len(run.rules) {
			continue
		}
		firstRule := run.rules[idx]
		if rw, ok := firstRule.(C.RuleWrapper); ok {
			if !rw.IsDisabled() {
				if ht, ok := firstRule.(ruleHitTracker); ok {
					ht.Hit()
				}
				if accept == nil || accept(firstRule, firstRule.Adapter()) {
					return firstRule, true
				}
			}
		} else if accept == nil || accept(firstRule, firstRule.Adapter()) {
			return firstRule, true
		}
		// Fallback when firstRule is disabled or rejected by accept (e.g., PASS / non-UDP):
		// resume linear evaluation from idx+1 to preserve exact scan semantics.
		for j := idx + 1; j < len(run.rules); j++ {
			r := run.rules[j]
			if matched, ada := r.Match(metadata, helper); matched && (accept == nil || accept(r, ada)) {
				return r, true
			}
		}
	}
	return nil, false
}
