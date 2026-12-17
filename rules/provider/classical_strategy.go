package provider

import (
	"fmt"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/rules/common"
	"github.com/metacubex/mihomo/rules/compiler"
)

type classicalStrategy struct {
	rules []C.Rule
	plan  *compiler.Plan
	count int
	parse common.ParseRuleFunc
}

func (c *classicalStrategy) Behavior() P.RuleBehavior {
	return P.Classical
}

func formatClassicalRuleDetail(rule C.Rule) string {
	ruleDetail := rule.RuleType().String()
	if payload := rule.Payload(); payload != "" {
		ruleDetail += "," + payload
	}
	return ruleDetail
}

func (c *classicalStrategy) Match(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	if c.plan != nil {
		if rule, ok := c.plan.MatchFirst(metadata, helper); ok {
			return true, formatClassicalRuleDetail(rule)
		}
		return false, ""
	}
	for _, rule := range c.rules {
		if m, _ := rule.Match(metadata, helper); m {
			return true, formatClassicalRuleDetail(rule)
		}
	}

	return false, ""
}

func (c *classicalStrategy) Count() int {
	return c.count
}

func (c *classicalStrategy) Reset() {
	c.rules = nil
	c.plan = nil
	c.count = 0
}

func (c *classicalStrategy) Insert(rule string) {
	r, err := c.payloadToRule(rule)
	if err != nil {
		log.Warnln("解析 classical 规则 [%s] 出错: %s", rule, err.Error())
	} else {
		c.rules = append(c.rules, r)
		c.count++
	}
}

func (c *classicalStrategy) payloadToRule(rule string) (C.Rule, error) {
	tp, payload, target, params := common.ParseRulePayload(rule, false)
	switch tp {
	case "MATCH", "RULE-SET", "SUB-RULE":
		return nil, fmt.Errorf("unsupported rule type on classical rule-set: %s", tp)
	}
	return c.parse(tp, payload, target, params, nil)
}

func (c *classicalStrategy) FinishInsert() {
	c.plan = compiler.Compile(c.rules)
}

func NewClassicalStrategy(parse common.ParseRuleFunc) *classicalStrategy {
	return &classicalStrategy{rules: []C.Rule{}, parse: parse}
}
