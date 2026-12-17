package compiler

// maxACTableCells caps the flattened DFA transition table (states * alphabet)
// at 2M int32 entries (~8 MiB) to avoid memory spikes on pathological inputs.
const maxACTableCells = 2_000_000

type keywordEntry struct {
	keyword string
	idx     int
}

type acAutomaton struct {
	byteClass  [256]uint8
	stride     int
	trans      []int32
	minRuleIdx []int32
}

func newACAutomaton(entries []keywordEntry) *acAutomaton {
	if len(entries) == 0 {
		return nil
	}

	var ac acAutomaton
	totalBytes := 0
	for _, e := range entries {
		totalBytes += len(e.keyword)
		for i := 0; i < len(e.keyword); i++ {
			b := e.keyword[i]
			if ac.byteClass[b] == 0 {
				if ac.stride >= 255 {
					return nil
				}
				ac.stride++
				ac.byteClass[b] = uint8(ac.stride)
			}
		}
	}
	if ac.stride == 0 || int64(totalBytes+1)*int64(ac.stride) > maxACTableCells {
		return nil
	}

	ac.trans = make([]int32, ac.stride)
	ac.minRuleIdx = []int32{-1}
	fail := []int32{0}

	for _, e := range entries {
		if e.keyword == "" {
			continue
		}
		state := int32(0)
		for i := 0; i < len(e.keyword); i++ {
			cls := int(ac.byteClass[e.keyword[i]]) - 1
			cell := int(state)*ac.stride + cls
			nxt := ac.trans[cell]
			if nxt == 0 {
				nxt = int32(len(ac.minRuleIdx))
				if int64(nxt+1)*int64(ac.stride) > maxACTableCells {
					return nil
				}
				ac.trans = append(ac.trans, make([]int32, ac.stride)...)
				ac.minRuleIdx = append(ac.minRuleIdx, -1)
				fail = append(fail, 0)
				ac.trans[cell] = nxt
			}
			state = nxt
		}
		if cur := ac.minRuleIdx[state]; cur == -1 || int32(e.idx) < cur {
			ac.minRuleIdx[state] = int32(e.idx)
		}
	}

	queue := make([]int32, 0, len(ac.minRuleIdx))
	for c := 0; c < ac.stride; c++ {
		if nxt := ac.trans[c]; nxt != 0 {
			fail[nxt] = 0
			queue = append(queue, nxt)
		}
	}

	for head := 0; head < len(queue); head++ {
		u := queue[head]
		if fIdx := ac.minRuleIdx[fail[u]]; fIdx != -1 {
			if ac.minRuleIdx[u] == -1 || fIdx < ac.minRuleIdx[u] {
				ac.minRuleIdx[u] = fIdx
			}
		}
		uBase := int(u) * ac.stride
		fBase := int(fail[u]) * ac.stride
		for c := 0; c < ac.stride; c++ {
			v := ac.trans[uBase+c]
			if v != 0 {
				fail[v] = ac.trans[fBase+c]
				queue = append(queue, v)
			} else {
				ac.trans[uBase+c] = ac.trans[fBase+c]
			}
		}
	}

	return &ac
}

func (ac *acAutomaton) findMin(s string) int {
	best := -1
	state := int32(0)
	for i := 0; i < len(s); i++ {
		cls := ac.byteClass[s[i]]
		if cls == 0 {
			state = 0
			continue
		}
		state = ac.trans[int(state)*ac.stride+int(cls-1)]
		if idx := int(ac.minRuleIdx[state]); idx != -1 {
			if best == -1 || idx < best {
				best = idx
				if best == 0 {
					return 0
				}
			}
		}
	}
	return best
}
