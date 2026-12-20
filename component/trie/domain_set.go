package trie

// Package succinct provides several succinct data types.
// Modify from https://github.com/openacid/succinct/blob/d4684c35d123f7528b14e03c24327231723db704/sskv.go

import (
	"sort"
	"strings"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/openacid/low/bitmap"
)

const (
	complexWildcardByte = byte('+')
	wildcardByte        = byte('*')
	domainStepByte      = byte('.')
)

type DomainSet struct {
	leaves, labelBitmap []uint64
	labels              []byte
	ranks, selects      []int32
}

type qElt struct{ s, e int }

// NewDomainSet creates a new *DomainSet struct, from a DomainTrie.
func (t *DomainTrie[T]) NewDomainSet() *DomainSet {
	reserveDomains := make([]string, 0)
	t.Foreach(func(domain string, data T) bool {
		reserveDomains = append(reserveDomains, utils.Reverse(domain))
		return true
	})
	// ensure that the same prefix is continuous
	// and according to the ascending sequence of length
	sort.Strings(reserveDomains)
	keys := reserveDomains
	if len(keys) == 0 {
		return nil
	}
	ss := &DomainSet{}
	lIdx := 0

	nodeID := 0
	queue := make([]qElt, 1, len(keys))
	queue[0] = qElt{0, len(keys)}
	next := make([]qElt, 0, len(keys))
	for col := 0; len(queue) > 0; col++ {
		for _, elt := range queue {
			if col == len(keys[elt.s]) {
				elt.s++
				// a leaf node
				setBit(&ss.leaves, nodeID, 1)
			}

			for j := elt.s; j < elt.e; {
				frm := j
				for ; j < elt.e && keys[j][col] == keys[frm][col]; j++ {
				}
				next = append(next, qElt{frm, j})
				ss.labels = append(ss.labels, keys[frm][col])
				setBit(&ss.labelBitmap, lIdx, 0)
				lIdx++
			}
			setBit(&ss.labelBitmap, lIdx, 1)
			lIdx++
			nodeID++
		}
		queue, next = next, queue[:0]
	}

	ss.init()
	return ss
}

// Has query for a key and return whether it presents in the DomainSet.
func (ss *DomainSet) Has(key string) bool {
	matched, _ := ss.match(key, false)
	return matched
}

// HasWithMatch query for a key and return whether it presents in the DomainSet,
// along with the matched rule pattern (e.g., "+.example.com" or "example.com").
func (ss *DomainSet) HasWithMatch(key string) (bool, string) {
	return ss.match(key, true)
}

func (ss *DomainSet) match(key string, needRule bool) (bool, string) {
	if ss == nil {
		return false, ""
	}
	originalKey := key
	isASCII := true
	for i := 0; i < len(key); i++ {
		if key[i] >= 0x80 {
			isASCII = false
			break
		}
	}
	var revLower string
	n := len(key)
	if !isASCII {
		revLower = strings.ToLower(utils.Reverse(key))
		n = len(revLower)
	}
	// no more labels in this node
	// skip character matching
	// go to next level
	nodeId, bmIdx := 0, 0
	type wildcardCursor struct {
		bmIdx, index int
	}
	var stackBuf [4]wildcardCursor
	stack := stackBuf[:0]
	for i := 0; i < n; i++ {
	RESTART:
		var c byte
		if isASCII {
			c = key[n-1-i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
		} else {
			c = revLower[i]
		}
		for ; ; bmIdx++ {
			if getBit(ss.labelBitmap, bmIdx) != 0 {
				for len(stack) > 0 {
					cursor := stack[len(stack)-1]
					stack = stack[0 : len(stack)-1]
					// back wildcard and find next node
					nextNodeId := countZeros(ss.labelBitmap, ss.ranks, cursor.bmIdx+1)
					j := cursor.index
					for ; j < n; j++ {
						var ch byte
						if isASCII {
							ch = key[n-1-j]
						} else {
							ch = revLower[j]
						}
						if ch == domainStepByte {
							break
						}
					}
					if j == n {
						if getBit(ss.leaves, nextNodeId) != 0 {
							if !needRule {
								return true, ""
							}
							// matched by wildcard, return the suffix pattern (strip leading dot to avoid "+..")
							suffix := originalKey[len(originalKey)-(cursor.index):]
							if len(suffix) > 0 && suffix[0] == '.' {
								suffix = suffix[1:]
							}
							return true, "+." + suffix
						}
						continue
					}
					nextBmIdx := selectIthOne(ss.labelBitmap, ss.ranks, ss.selects, nextNodeId-1) + 1
					for ; getBit(ss.labelBitmap, nextBmIdx) == 0; nextBmIdx++ {
						if ss.labels[nextBmIdx-nextNodeId] == domainStepByte {
							bmIdx = nextBmIdx
							nodeId = nextNodeId
							i = j
							goto RESTART
						}
					}
				}
				return false, ""
			}
			// handle wildcard for domain
			if ss.labels[bmIdx-nodeId] == complexWildcardByte {
				if !needRule {
					return true, ""
				}
				// matched by complex wildcard (+), return the suffix pattern (strip leading dot to avoid "+..")
				suffix := originalKey[len(originalKey)-i:]
				if len(suffix) > 0 && suffix[0] == '.' {
					suffix = suffix[1:]
				}
				return true, "+." + suffix
			} else if ss.labels[bmIdx-nodeId] == wildcardByte {
				cursor := wildcardCursor{}
				cursor.bmIdx = bmIdx
				cursor.index = i
				stack = append(stack, cursor)
			} else if ss.labels[bmIdx-nodeId] == c {
				break
			}
		}
		nodeId = bmIdx - nodeId + 1 // countZeros(ss.labelBitmap, ss.ranks, bmIdx+1)
		if i == n-1 {
			if getBit(ss.leaves, nodeId) != 0 {
				if !needRule {
					return true, ""
				}
				return true, originalKey
			}
			if len(stack) == 0 {
				return false, ""
			}
			bmIdx = selectIthOne(ss.labelBitmap, ss.ranks, ss.selects, nodeId)
			goto RESTART
		}
		bmIdx = selectIthOne(ss.labelBitmap, ss.ranks, ss.selects, nodeId-1) + 1
	}

	if getBit(ss.leaves, nodeId) != 0 {
		// exact match
		if !needRule {
			return true, ""
		}
		return true, originalKey
	}
	return false, ""
}

func (ss *DomainSet) keys(f func(key string) bool) {
	var currentKey []byte
	var traverse func(int, int) bool
	traverse = func(nodeId, bmIdx int) bool {
		if getBit(ss.leaves, nodeId) != 0 {
			if !f(string(currentKey)) {
				return false
			}
		}

		for ; ; bmIdx++ {
			if getBit(ss.labelBitmap, bmIdx) != 0 {
				return true
			}
			nextLabel := ss.labels[bmIdx-nodeId]
			currentKey = append(currentKey, nextLabel)
			nextNodeId := bmIdx - nodeId + 1 // countZeros(ss.labelBitmap, ss.ranks, bmIdx+1)
			nextBmIdx := selectIthOne(ss.labelBitmap, ss.ranks, ss.selects, nextNodeId-1) + 1
			if !traverse(nextNodeId, nextBmIdx) {
				return false
			}
			currentKey = currentKey[:len(currentKey)-1]
		}
	}

	traverse(0, 0)
	return
}

func (ss *DomainSet) Foreach(f func(key string) bool) {
	ss.keys(func(key string) bool {
		return f(utils.Reverse(key))
	})
}

// MatchDomain implements C.DomainMatcher
func (ss *DomainSet) MatchDomain(domain string) bool {
	return ss.Has(domain)
}

func setBit(bm *[]uint64, i int, v int) {
	for i>>6 >= len(*bm) {
		*bm = append(*bm, 0)
	}
	(*bm)[i>>6] |= uint64(v) << uint(i&63)
}

func getBit(bm []uint64, i int) uint64 {
	return bm[i>>6] & (1 << uint(i&63))
}

// init builds pre-calculated cache to speed up rank() and select()
func (ss *DomainSet) init() {
	ss.selects, ss.ranks = bitmap.IndexSelect32R64(ss.labelBitmap)
}

// countZeros counts the number of "0" in a bitmap before the i-th bit(excluding
// the i-th bit) on behalf of rank index.
// E.g.:
//
//	countZeros("010010", 4) == 3
//	//          012345
func countZeros(bm []uint64, ranks []int32, i int) int {
	a, _ := bitmap.Rank64(bm, ranks, int32(i))
	return i - int(a)
}

// selectIthOne returns the index of the i-th "1" in a bitmap, on behalf of rank
// and select indexes.
// E.g.:
//
//	selectIthOne("010010", 1) == 4
//	//            012345
func selectIthOne(bm []uint64, ranks, selects []int32, i int) int {
	a, _ := bitmap.Select32R64(bm, selects, ranks, int32(i))
	return int(a)
}
