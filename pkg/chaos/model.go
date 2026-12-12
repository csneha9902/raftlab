package chaos

import (
	"fmt"
	"sort"

	"github.com/anishathalye/porcupine"
	"github.com/csneha9902/raftlab/pkg/kv"
)

// KVInput describes one client invocation in a Porcupine history.
type KVInput struct {
	Op    kv.OpType
	Key   string
	Value string
}

// KVOutput describes one client response in a Porcupine history.
type KVOutput struct {
	Value string
	Found bool
}

// KVState represents the per-key value inside a partitioned Porcupine model.
type KVState struct {
	Present bool
	Value   string
}

// KVModel returns a Porcupine Model partitioned by Key for linearizability verification.
func KVModel() porcupine.Model {
	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[string][]porcupine.Operation)
			var keys []string
			for _, op := range history {
				in := op.Input.(KVInput)
				if _, exists := byKey[in.Key]; !exists {
					keys = append(keys, in.Key)
				}
				byKey[in.Key] = append(byKey[in.Key], op)
			}
			sort.Strings(keys)
			parts := make([][]porcupine.Operation, len(keys))
			for i, k := range keys {
				parts[i] = byKey[k]
			}
			return parts
		},
		Init: func() interface{} {
			return KVState{}
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(KVState)
			in := input.(KVInput)
			out := output.(KVOutput)

			switch in.Op {
			case kv.OpGet:
				return out.Found == st.Present && out.Value == st.Value, st
			case kv.OpPut:
				return true, KVState{Present: true, Value: in.Value}
			case kv.OpAppend:
				return true, KVState{Present: true, Value: st.Value + in.Value}
			default:
				return false, st
			}
		},
		Equal: func(s1, s2 interface{}) bool {
			return s1.(KVState) == s2.(KVState)
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(KVInput)
			out := output.(KVOutput)
			switch in.Op {
			case kv.OpGet:
				return fmt.Sprintf("Get(%q) -> (%q, %v)", in.Key, out.Value, out.Found)
			case kv.OpPut:
				return fmt.Sprintf("Put(%q, %q)", in.Key, in.Value)
			case kv.OpAppend:
				return fmt.Sprintf("Append(%q, %q)", in.Key, in.Value)
			default:
				return "Unknown"
			}
		},
		DescribeState: func(state interface{}) string {
			st := state.(KVState)
			if !st.Present {
				return "<unset>"
			}
			return fmt.Sprintf("%q", st.Value)
		},
	}
}

// CheckLinearizableCustom is a small standalone per-key backtracking linearizability checker
// used to cross-check Porcupine's model semantics on bounded histories.
func CheckLinearizableCustom(history []porcupine.Operation) bool {
	byKey := make(map[string][]porcupine.Operation)
	for _, op := range history {
		in := op.Input.(KVInput)
		byKey[in.Key] = append(byKey[in.Key], op)
	}
	for _, ops := range byKey {
		if !checkSingleKeyLinearizable(ops) {
			return false
		}
	}
	return true
}

func checkSingleKeyLinearizable(ops []porcupine.Operation) bool {
	if len(ops) == 0 {
		return true
	}
	n := len(ops)
	used := make([]bool, n)

	// Sort by Call timestamp to prune faster when selecting next linearizable step.
	sorted := append([]porcupine.Operation(nil), ops...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Call != sorted[j].Call {
			return sorted[i].Call < sorted[j].Call
		}
		return sorted[i].Return < sorted[j].Return
	})

	type memoKey struct {
		mask  uint64
		state KVState
	}
	visitedFailed := make(map[memoKey]bool)
	useMemo := n <= 64

	var dfs func(doneCount int, st KVState, mask uint64) bool
	dfs = func(doneCount int, st KVState, mask uint64) bool {
		if doneCount == n {
			return true
		}
		if useMemo && visitedFailed[memoKey{mask: mask, state: st}] {
			return false
		}

		// Earliest Return among unused operations is an upper bound on the next linearization point:
		// any candidate whose Call > minUnusedReturn cannot precede that already-returned operation.
		minReturn := int64(0)
		hasMin := false
		for i := 0; i < n; i++ {
			if !used[i] {
				if !hasMin || sorted[i].Return < minReturn {
					minReturn = sorted[i].Return
					hasMin = true
				}
			}
		}

		for i := 0; i < n; i++ {
			if used[i] {
				continue
			}
			if sorted[i].Call > minReturn {
				break
			}
			in := sorted[i].Input.(KVInput)
			out := sorted[i].Output.(KVOutput)
			ok, nextSt := stepKV(st, in, out)
			if !ok {
				continue
			}
			used[i] = true
			nextMask := mask
			if useMemo {
				nextMask |= uint64(1) << uint(i)
			}
			if dfs(doneCount+1, nextSt, nextMask) {
				return true
			}
			used[i] = false
		}

		if useMemo {
			visitedFailed[memoKey{mask: mask, state: st}] = true
		}
		return false
	}

	return dfs(0, KVState{}, 0)
}

func stepKV(st KVState, in KVInput, out KVOutput) (bool, KVState) {
	switch in.Op {
	case kv.OpGet:
		return out.Found == st.Present && out.Value == st.Value, st
	case kv.OpPut:
		return true, KVState{Present: true, Value: in.Value}
	case kv.OpAppend:
		return true, KVState{Present: true, Value: st.Value + in.Value}
	default:
		return false, st
	}
}
