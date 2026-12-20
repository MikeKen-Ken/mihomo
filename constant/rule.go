package constant

import (
	"math"
	"time"
)

// Rule Type
const (
	Domain RuleType = iota
	DomainSuffix
	DomainKeyword
	DomainRegex
	DomainWildcard
	GEOSITE
	GEOIP
	SrcGEOIP
	IPASN
	SrcIPASN
	IPCIDR
	SrcIPCIDR
	IPSuffix
	SrcIPSuffix
	SrcPort
	DstPort
	InPort
	DSCP
	InUser
	InName
	InType
	ProcessName
	ProcessPath
	ProcessNameRegex
	ProcessPathRegex
	ProcessNameWildcard
	ProcessPathWildcard
	RuleSet
	Network
	Uid
	SubRules
	MATCH
	AND
	OR
	NOT
)

type RuleType int

func (rt RuleType) String() string {
	switch rt {
	case Domain:
		return "Domain"
	case DomainSuffix:
		return "DomainSuffix"
	case DomainKeyword:
		return "DomainKeyword"
	case DomainRegex:
		return "DomainRegex"
	case DomainWildcard:
		return "DomainWildcard"
	case GEOSITE:
		return "GeoSite"
	case GEOIP:
		return "GeoIP"
	case SrcGEOIP:
		return "SrcGeoIP"
	case IPASN:
		return "IPASN"
	case SrcIPASN:
		return "SrcIPASN"
	case IPCIDR:
		return "IPCIDR"
	case SrcIPCIDR:
		return "SrcIPCIDR"
	case IPSuffix:
		return "IPSuffix"
	case SrcIPSuffix:
		return "SrcIPSuffix"
	case SrcPort:
		return "SrcPort"
	case DstPort:
		return "DstPort"
	case InPort:
		return "InPort"
	case InUser:
		return "InUser"
	case InName:
		return "InName"
	case InType:
		return "InType"
	case ProcessName:
		return "ProcessName"
	case ProcessPath:
		return "ProcessPath"
	case ProcessNameRegex:
		return "ProcessNameRegex"
	case ProcessPathRegex:
		return "ProcessPathRegex"
	case ProcessNameWildcard:
		return "ProcessNameWildcard"
	case ProcessPathWildcard:
		return "ProcessPathWildcard"
	case MATCH:
		return "Match"
	case RuleSet:
		return "RuleSet"
	case Network:
		return "Network"
	case DSCP:
		return "DSCP"
	case Uid:
		return "Uid"
	case SubRules:
		return "SubRules"
	case AND:
		return "AND"
	case OR:
		return "OR"
	case NOT:
		return "NOT"
	default:
		return "Unknown"
	}
}

type Rule interface {
	RuleType() RuleType
	Match(metadata *Metadata, helper RuleMatchHelper) (bool, string)
	Adapter() string
	Payload() string
	ProviderNames() []string
	// MatchDetail returns the detail of the last match (e.g., "DOMAIN-SUFFIX,example.com" for a rule-set)
	// Returns empty string for most rule types, mainly used for RULE-SET to return the internal matched rule
	MatchDetail() string
}

type RuleWrapper interface {
	Rule

	// SetDisabled to set enable/disable rule
	SetDisabled(v bool)
	// IsDisabled return rule is disabled or not
	IsDisabled() bool

	// HitCount for statistics
	HitCount() uint64
	// HitAt for statistics
	HitAt() time.Time
	// MissCount for statistics
	MissCount() uint64
	// MissAt for statistics
	MissAt() time.Time

	// Unwrap return Rule
	Unwrap() Rule
}

const ruleSetMatchCacheInlineCap = 8

type RuleSetMatchKey struct {
	ProviderName string
	IsSrc        bool
	NoResolveIP  bool
	MetaGen      uint8
}

type RuleSetMatchEntry struct {
	Key     RuleSetMatchKey
	Matched bool
	Detail  string
}

// RuleSetMatchCache is a single-goroutine per-connection memoization cache
// for RuleSet evaluations during rule matching.
type RuleSetMatchCache struct {
	MetaGen uint8
	inline  [ruleSetMatchCacheInlineCap]RuleSetMatchEntry
	n       int
	extra   []RuleSetMatchEntry
	index   map[RuleSetMatchKey]int
}

func (c *RuleSetMatchCache) BumpMetaGen() {
	if c == nil {
		return
	}
	if c.MetaGen == math.MaxUint8 {
		c.MetaGen = 0
		c.n = 0
		clear(c.inline[:])
		clear(c.extra)
		c.extra = c.extra[:0]
		clear(c.index)
		return
	}
	c.MetaGen++
}

func (c *RuleSetMatchCache) Lookup(key RuleSetMatchKey) (matched bool, detail string, ok bool) {
	if c == nil {
		return false, "", false
	}
	if c.index != nil {
		if idx, found := c.index[key]; found {
			entry := c.extra[idx]
			return entry.Matched, entry.Detail, true
		}
		return false, "", false
	}
	for i := 0; i < c.n; i++ {
		if c.inline[i].Key == key {
			return c.inline[i].Matched, c.inline[i].Detail, true
		}
	}
	return false, "", false
}

func (c *RuleSetMatchCache) Store(key RuleSetMatchKey, matched bool, detail string) {
	if c == nil {
		return
	}
	if c.index != nil {
		if idx, found := c.index[key]; found {
			c.extra[idx].Matched = matched
			c.extra[idx].Detail = detail
			return
		}
		c.index[key] = len(c.extra)
		c.extra = append(c.extra, RuleSetMatchEntry{Key: key, Matched: matched, Detail: detail})
		return
	}
	for i := 0; i < c.n; i++ {
		if c.inline[i].Key == key {
			c.inline[i].Matched = matched
			c.inline[i].Detail = detail
			return
		}
	}
	if c.n < len(c.inline) {
		c.inline[c.n] = RuleSetMatchEntry{Key: key, Matched: matched, Detail: detail}
		c.n++
		return
	}
	c.extra = make([]RuleSetMatchEntry, c.n, c.n+8)
	c.index = make(map[RuleSetMatchKey]int, c.n+8)
	copy(c.extra, c.inline[:c.n])
	for i := range c.extra {
		c.index[c.extra[i].Key] = i
	}
	c.index[key] = len(c.extra)
	c.extra = append(c.extra, RuleSetMatchEntry{Key: key, Matched: matched, Detail: detail})
}

type RuleMatchHelper struct {
	ResolveIP    func()
	FindProcess  func()
	RuleSetCache *RuleSetMatchCache
}

type RuleGroup interface {
	Rule
	GetRecodeSize() int
}
