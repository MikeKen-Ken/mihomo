package compiler

import (
	"strings"

	"github.com/metacubex/mihomo/component/wildcard"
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
	stepProcessRun
)

type step struct {
	kind stepKind
	raw  C.Rule
	run  *domainRun
	prun *processRun
}

type processWildcardKind uint8

const (
	pwExact processWildcardKind = iota
	pwPrefix
	pwSuffix
	pwContains
	pwGlob
)

type processWildcardEntry struct {
	kind    processWildcardKind
	pattern string
	idx     int
}

type processRun struct {
	rules     []C.Rule
	exact     map[string]int
	wildcards []processWildcardEntry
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

func isCompilableProcessRule(r C.Rule) bool {
	if r == nil || r.Payload() == "" {
		return false
	}
	switch r.RuleType() {
	case C.ProcessName, C.ProcessNameWildcard:
		return true
	default:
		return false
	}
}

func classifyProcessWildcard(patternLower string) (processWildcardKind, string) {
	if !strings.ContainsAny(patternLower, "*?") {
		return pwExact, patternLower
	}
	if strings.ContainsRune(patternLower, '?') {
		return pwGlob, patternLower
	}
	if strings.HasPrefix(patternLower, "*") && strings.HasSuffix(patternLower, "*") && len(patternLower) > 2 {
		inner := patternLower[1 : len(patternLower)-1]
		if !strings.ContainsRune(inner, '*') {
			return pwContains, inner
		}
	}
	if strings.HasSuffix(patternLower, "*") && strings.IndexByte(patternLower, '*') == len(patternLower)-1 {
		return pwPrefix, patternLower[:len(patternLower)-1]
	}
	if strings.HasPrefix(patternLower, "*") && strings.IndexByte(patternLower[1:], '*') == -1 {
		return pwSuffix, patternLower[1:]
	}
	return pwGlob, patternLower
}

func buildProcessRun(rules []C.Rule) *processRun {
	pr := &processRun{rules: rules}
	for idx, r := range rules {
		payload := strings.ToLower(r.Payload())
		switch r.RuleType() {
		case C.ProcessName:
			if pr.exact == nil {
				pr.exact = make(map[string]int)
			}
			pr.exact[payload] = idx
		case C.ProcessNameWildcard:
			kind, pat := classifyProcessWildcard(payload)
			if kind == pwExact {
				if pr.exact == nil {
					pr.exact = make(map[string]int)
				}
				if _, exists := pr.exact[pat]; !exists {
					pr.exact[pat] = idx
				}
				continue
			}
			pr.wildcards = append(pr.wildcards, processWildcardEntry{
				kind:    kind,
				pattern: pat,
				idx:     idx,
			})
		}
	}
	return pr
}

func (pr *processRun) firstMatch(procLower string) int {
	if procLower == "" {
		return len(pr.rules)
	}
	bestIdx := len(pr.rules)
	if len(pr.exact) > 0 {
		if idx, ok := pr.exact[procLower]; ok && idx < bestIdx {
			bestIdx = idx
			if bestIdx == 0 {
				return 0
			}
		}
	}
	for _, w := range pr.wildcards {
		if w.idx >= bestIdx {
			break
		}
		var matched bool
		switch w.kind {
		case pwPrefix:
			matched = strings.HasPrefix(procLower, w.pattern)
		case pwSuffix:
			matched = strings.HasSuffix(procLower, w.pattern)
		case pwContains:
			matched = strings.Contains(procLower, w.pattern)
		default:
			matched = wildcard.Match(w.pattern, procLower)
		}
		if matched {
			bestIdx = w.idx
			break
		}
	}
	return bestIdx
}

// Compile compiles contiguous side-effect-free domain or process-name rules into
// indexed lookup runs while strictly preserving original rule evaluation order and semantics.
func Compile(rules []C.Rule) *Plan {
	if len(rules) == 0 {
		return &Plan{}
	}

	steps := make([]step, 0, len(rules))
	i := 0
	for i < len(rules) {
		if isCompilableProcessRule(rules[i]) {
			runStart := i
			seenExact := make(map[string]struct{})
			for i < len(rules) && isCompilableProcessRule(rules[i]) {
				r := rules[i]
				payload := strings.ToLower(r.Payload())
				if r.RuleType() == C.ProcessName {
					if _, ok := seenExact[payload]; ok {
						break
					}
					seenExact[payload] = struct{}{}
				} else if !strings.ContainsAny(payload, "*?") {
					if _, ok := seenExact[payload]; ok {
						break
					}
					seenExact[payload] = struct{}{}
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
				kind: stepProcessRun,
				prun: buildProcessRun(runRules),
			})
			continue
		}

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

		if st.kind == stepProcessRun {
			if helper.FindProcess != nil {
				helper.FindProcess()
			}
			proc := metadata.ProcessLower()
			if proc == "" {
				continue
			}
			prun := st.prun
			idx := prun.firstMatch(proc)
			if idx >= len(prun.rules) {
				continue
			}
			firstRule := prun.rules[idx]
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
			for j := idx + 1; j < len(prun.rules); j++ {
				r := prun.rules[j]
				if matched, ada := r.Match(metadata, helper); matched && (accept == nil || accept(r, ada)) {
					return r, true
				}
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
