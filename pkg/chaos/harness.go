package chaos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/csneha9902/raftlab/pkg/client"
	"github.com/csneha9902/raftlab/pkg/kv"
	"github.com/csneha9902/raftlab/pkg/raft"
	"github.com/csneha9902/raftlab/pkg/storage"
	"github.com/csneha9902/raftlab/pkg/transport"
)

type ScenarioKind int

const (
	ScenarioLeaderCrash ScenarioKind = iota
	ScenarioFollowerCrashRestart
	ScenarioMinorityPartition
	ScenarioPartitionAndHeal
	ScenarioRepeatedRandomCrashes
	ScenarioPacketLossReorderDup
)

func (s ScenarioKind) String() string {
	switch s {
	case ScenarioLeaderCrash:
		return "LeaderCrash"
	case ScenarioFollowerCrashRestart:
		return "FollowerCrashRestart"
	case ScenarioMinorityPartition:
		return "MinorityPartition"
	case ScenarioPartitionAndHeal:
		return "PartitionAndHeal"
	case ScenarioRepeatedRandomCrashes:
		return "RepeatedRandomCrashes"
	case ScenarioPacketLossReorderDup:
		return "PacketLossReorderDup"
	default:
		return "Unknown"
	}
}

type simKVEndpoint struct {
	mu      sync.RWMutex
	net     *transport.SimNetwork
	servers map[string]*kv.Server
}

func (e *simKVEndpoint) Call(ctx context.Context, nodeID string, cmd kv.Command) (kv.Reply, error) {
	if !e.net.IsNodeUp(nodeID) {
		return kv.Reply{}, errors.New("node down")
	}
	e.mu.RLock()
	srv := e.servers[nodeID]
	e.mu.RUnlock()
	if srv == nil {
		return kv.Reply{}, errors.New("server down")
	}
	return srv.Execute(ctx, cmd), nil
}

// Cluster manages a simulated 5-node RaftKV cluster plus continuous invariant checking.
type Cluster struct {
	mu          sync.Mutex
	seed        int64
	ids         []string
	net         *transport.SimNetwork
	stores      map[string]*storage.MemStorage
	nodes       map[string]*raft.Node
	servers     map[string]*kv.Server
	endpoint    *simKVEndpoint
	committedBy map[uint64]raft.LogEntry
	readMode    kv.ReadMode
}

func NewCluster(numNodes int, seed int64, readMode kv.ReadMode) (*Cluster, error) {
	net := transport.NewSimNetwork(seed)
	ids := make([]string, numNodes)
	for i := 0; i < numNodes; i++ {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}

	c := &Cluster{
		seed:        seed,
		ids:         ids,
		net:         net,
		stores:      make(map[string]*storage.MemStorage, numNodes),
		nodes:       make(map[string]*raft.Node, numNodes),
		servers:     make(map[string]*kv.Server, numNodes),
		committedBy: make(map[uint64]raft.LogEntry),
		readMode:    readMode,
		endpoint: &simKVEndpoint{
			net:     net,
			servers: make(map[string]*kv.Server, numNodes),
		},
	}

	for _, id := range ids {
		c.stores[id] = storage.NewMemStorage()
		if err := c.startNodeLocked(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *Cluster) startNodeLocked(id string) error {
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	applyCh := make(chan raft.ApplyMsg, 512)
	cfg := raft.Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 85 * time.Millisecond,
		HeartbeatInterval:  12 * time.Millisecond,
		RPCTimeout:         28 * time.Millisecond,
		Seed:               c.seed*31 + int64(id[len(id)-1]),
		AppendNoOpOnElect:  true,
	}
	node, err := raft.NewNode(cfg, c.stores[id], c.net.NodeTransport(id), applyCh)
	if err != nil {
		return err
	}
	srv := kv.NewServer(node, applyCh, c.readMode)
	c.nodes[id] = node
	c.servers[id] = srv
	c.endpoint.mu.Lock()
	c.endpoint.servers[id] = srv
	c.endpoint.mu.Unlock()
	c.net.Register(id, node)
	node.Start()
	return nil
}

func (c *Cluster) CrashNode(id string) {
	c.mu.Lock()
	c.net.SetNodeUp(id, false)
	srv := c.servers[id]
	c.servers[id] = nil
	c.nodes[id] = nil
	c.endpoint.mu.Lock()
	delete(c.endpoint.servers, id)
	c.endpoint.mu.Unlock()
	c.mu.Unlock()

	if srv != nil {
		srv.Close()
	}
}

func (c *Cluster) RestartNode(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodes[id] != nil {
		return nil
	}
	return c.startNodeLocked(id)
}

func (c *Cluster) Close() {
	c.mu.Lock()
	servers := make([]*kv.Server, 0, len(c.servers))
	for _, id := range c.ids {
		c.net.SetNodeUp(id, false)
		if c.servers[id] != nil {
			servers = append(servers, c.servers[id])
			c.servers[id] = nil
		}
		c.nodes[id] = nil
	}
	c.endpoint.mu.Lock()
	c.endpoint.servers = make(map[string]*kv.Server)
	c.endpoint.mu.Unlock()
	c.mu.Unlock()

	for _, srv := range servers {
		srv.Close()
	}
	_ = c.net.Close()
}

func (c *Cluster) LiveNodes() []*raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*raft.Node
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			out = append(out, c.nodes[id])
		}
	}
	return out
}

func (c *Cluster) CurrentLeader() string {
	for _, n := range c.LiveNodes() {
		if _, ok := n.State(); ok {
			return n.Inspect().ID
		}
	}
	return ""
}

func (c *Cluster) WaitLeader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id := c.CurrentLeader(); id != "" {
			return id, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return "", fmt.Errorf("timed out waiting for leader after %s", timeout)
}

// CheckInvariants enforces all four safety properties on the live cluster:
// 1. Election safety (<= 1 leader per term)
// 2. Log matching property
// 3. Committed entries never lost or changed
// 4. All state machines apply the exact same sequence of commands
func (c *Cluster) CheckInvariants() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var insps []raft.NodeInspection
	var applied [][]kv.AppliedRecord
	for _, id := range c.ids {
		if c.nodes[id] != nil {
			insps = append(insps, c.nodes[id].Inspect())
		}
		if c.servers[id] != nil {
			_, hist := c.servers[id].SnapshotState()
			applied = append(applied, hist)
		}
	}

	// 1. At most one leader per term.
	leadersByTerm := make(map[uint64]string)
	for _, in := range insps {
		if in.Role == raft.Leader {
			if prev, exists := leadersByTerm[in.CurrentTerm]; exists && prev != in.ID {
				return fmt.Errorf("election safety violated in term %d: leaders %s and %s", in.CurrentTerm, prev, in.ID)
			}
			leadersByTerm[in.CurrentTerm] = in.ID
		}
	}

	// 2. Log matching property across all live nodes.
	for i := 0; i < len(insps); i++ {
		for j := i + 1; j < len(insps); j++ {
			a, b := insps[i], insps[j]
			limit := len(a.Log)
			if len(b.Log) < limit {
				limit = len(b.Log)
			}
			matchingTermSeen := false
			for idx := limit - 1; idx >= 1; idx-- {
				if a.Log[idx].Term == b.Log[idx].Term {
					matchingTermSeen = true
				}
				if matchingTermSeen && (a.Log[idx].Term != b.Log[idx].Term || !bytes.Equal(a.Log[idx].Command, b.Log[idx].Command)) {
					return fmt.Errorf("log matching violated between %s and %s at index %d", a.ID, b.ID, idx)
				}
			}
		}
	}

	// 3. Committed entries are never lost or mutated.
	for _, in := range insps {
		if in.CommitIndex >= uint64(len(in.Log)) {
			return fmt.Errorf("node %s commitIndex=%d >= len(log)=%d", in.ID, in.CommitIndex, len(in.Log))
		}
		for idx := uint64(1); idx <= in.CommitIndex; idx++ {
			cur := in.Log[idx]
			if prev, seen := c.committedBy[idx]; seen {
				if prev.Term != cur.Term || !bytes.Equal(prev.Command, cur.Command) {
					return fmt.Errorf("committed entry changed at index %d on %s: prev=(term=%d) cur=(term=%d)", idx, in.ID, prev.Term, cur.Term)
				}
			} else {
				var cmdCopy []byte
				if len(cur.Command) > 0 {
					cmdCopy = make([]byte, len(cur.Command))
					copy(cmdCopy, cur.Command)
				}
				c.committedBy[idx] = raft.LogEntry{Index: cur.Index, Term: cur.Term, Command: cmdCopy}
			}
		}
	}

	// 4. All state machines apply the exact same sequence of commands.
	for i := 0; i < len(applied); i++ {
		for j := i + 1; j < len(applied); j++ {
			a, b := applied[i], applied[j]
			limit := len(a)
			if len(b) < limit {
				limit = len(b)
			}
			for k := 0; k < limit; k++ {
				if a[k] != b[k] {
					return fmt.Errorf("state machine divergence at applied offset %d: %+v vs %+v", k, a[k], b[k])
				}
			}
		}
	}

	return nil
}

// RunScenario executes one seeded chaos scenario, runs continuous invariant checks,
// and validates the resulting client history with Porcupine.
func RunScenario(scenario ScenarioKind, seed int64) (porcupine.CheckResult, porcupine.LinearizationInfo, []porcupine.Operation, error) {
	c, err := NewCluster(5, seed, kv.ReadViaReadIndex)
	if err != nil {
		return porcupine.Unknown, porcupine.LinearizationInfo{}, nil, err
	}
	defer c.Close()

	if _, err := c.WaitLeader(2 * time.Second); err != nil {
		return porcupine.Unknown, porcupine.LinearizationInfo{}, nil, err
	}

	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x7f4a7c159e3779b9))
	epoch := time.Now()

	// Start invariant monitor goroutine.
	stopMonitor := make(chan struct{})
	invErrCh := make(chan error, 1)
	var monWG sync.WaitGroup
	monWG.Add(1)
	go func() {
		defer monWG.Done()
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopMonitor:
				return
			case <-ticker.C:
				if err := c.CheckInvariants(); err != nil {
					select {
					case invErrCh <- err:
					default:
					}
					return
				}
			}
		}
	}()

	// Launch concurrent clients issuing Put, Append, and Get across keys.
	const numClients = 4
	const opsPerClient = 10
	keys := []string{"k0", "k1"}

	var opMu sync.Mutex
	var history []porcupine.Operation
	var clientErr error

	var clientWG sync.WaitGroup
	for cid := 0; cid < numClients; cid++ {
		clientWG.Add(1)
		go func(id int) {
			defer clientWG.Done()
			clerk := client.NewClerk(c.ids, c.endpoint)
			localRng := rand.New(rand.NewPCG(uint64(seed+int64(id)+1), uint64(id*97+13)))

			for step := 0; step < opsPerClient; step++ {
				key := keys[localRng.IntN(len(keys))]
				opChoice := localRng.IntN(3)

				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				callT := time.Since(epoch).Nanoseconds()

				var in KVInput
				var out KVOutput
				var opErr error

				switch opChoice {
				case 0:
					in = KVInput{Op: kv.OpGet, Key: key}
					val, found, err := clerk.Get(ctx, key)
					out = KVOutput{Value: val, Found: found}
					opErr = err
				case 1:
					val := fmt.Sprintf("v-%d-%d", id, step)
					in = KVInput{Op: kv.OpPut, Key: key, Value: val}
					opErr = clerk.Put(ctx, key, val)
				case 2:
					val := fmt.Sprintf("a%d-%d,", id, step)
					in = KVInput{Op: kv.OpAppend, Key: key, Value: val}
					opErr = clerk.Append(ctx, key, val)
				}
				retT := time.Since(epoch).Nanoseconds()
				cancel()

				if opErr != nil {
					opMu.Lock()
					if clientErr == nil {
						clientErr = fmt.Errorf("client %d op %v failed: %w", id, in.Op, opErr)
					}
					opMu.Unlock()
					return
				}

				opMu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: id,
					Input:    in,
					Call:     callT,
					Output:   out,
					Return:   retT,
				})
				opMu.Unlock()

				time.Sleep(time.Duration(2+localRng.IntN(6)) * time.Millisecond)
			}
		}(cid)
	}

	// Execute fault schedule concurrently with client load.
	faultDone := make(chan error, 1)
	go func() {
		faultDone <- injectScenarioFaults(c, scenario, rng)
	}()

	clientWG.Wait()
	fErr := <-faultDone
	close(stopMonitor)
	monWG.Wait()

	select {
	case invErr := <-invErrCh:
		return porcupine.Unknown, porcupine.LinearizationInfo{}, history, invErr
	default:
	}
	if err := c.CheckInvariants(); err != nil {
		return porcupine.Unknown, porcupine.LinearizationInfo{}, history, err
	}
	if fErr != nil {
		return porcupine.Unknown, porcupine.LinearizationInfo{}, history, fErr
	}
	if clientErr != nil {
		return porcupine.Unknown, porcupine.LinearizationInfo{}, history, clientErr
	}

	res, info := porcupine.CheckOperationsVerbose(KVModel(), history, 5*time.Second)
	return res, info, history, nil
}

func injectScenarioFaults(c *Cluster, scenario ScenarioKind, rng *rand.Rand) error {
	switch scenario {
	case ScenarioLeaderCrash:
		for round := 0; round < 2; round++ {
			time.Sleep(55 * time.Millisecond)
			leader, err := c.WaitLeader(2 * time.Second)
			if err != nil {
				return err
			}
			c.CrashNode(leader)
			time.Sleep(90 * time.Millisecond)
			if err := c.RestartNode(leader); err != nil {
				return err
			}
		}

	case ScenarioFollowerCrashRestart:
		for round := 0; round < 3; round++ {
			time.Sleep(45 * time.Millisecond)
			leader := c.CurrentLeader()
			var followers []string
			for _, id := range c.ids {
				if id != leader {
					followers = append(followers, id)
				}
			}
			victim := followers[rng.IntN(len(followers))]
			c.CrashNode(victim)
			time.Sleep(75 * time.Millisecond)
			if err := c.RestartNode(victim); err != nil {
				return err
			}
		}

	case ScenarioMinorityPartition:
		for round := 0; round < 2; round++ {
			time.Sleep(45 * time.Millisecond)
			leader := c.CurrentLeader()
			var rest []string
			for _, id := range c.ids {
				if id != leader {
					rest = append(rest, id)
				}
			}
			if leader != "" && len(rest) >= 4 {
				// Isolate leader + 1 follower (minority 2 vs majority 3).
				minority := []string{leader, rest[0]}
				majority := rest[1:]
				c.net.Partition(minority, majority)
				time.Sleep(110 * time.Millisecond)
				c.net.Heal()
			}
		}

	case ScenarioPartitionAndHeal:
		for round := 0; round < 3; round++ {
			perm := append([]string(nil), c.ids...)
			rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
			c.net.Partition(perm[:2], perm[2:])
			time.Sleep(95 * time.Millisecond)
			c.net.Heal()
			time.Sleep(50 * time.Millisecond)
		}

	case ScenarioRepeatedRandomCrashes:
		crashed := make(map[string]bool)
		for round := 0; round < 5; round++ {
			time.Sleep(45 * time.Millisecond)
			if len(crashed) < 2 {
				var up []string
				for _, id := range c.ids {
					if !crashed[id] {
						up = append(up, id)
					}
				}
				victim := up[rng.IntN(len(up))]
				c.CrashNode(victim)
				crashed[victim] = true
			} else {
				var down []string
				for id := range crashed {
					down = append(down, id)
				}
				revive := down[rng.IntN(len(down))]
				if err := c.RestartNode(revive); err != nil {
					return err
				}
				delete(crashed, revive)
			}
		}
		for id := range crashed {
			if err := c.RestartNode(id); err != nil {
				return err
			}
		}

	case ScenarioPacketLossReorderDup:
		c.net.SetFaults(transport.FaultConfig{
			DropRate:   0.15,
			DupRate:    0.20,
			MinDelay:   1 * time.Millisecond,
			MaxDelay:   7 * time.Millisecond,
			ReorderGap: 10 * time.Millisecond,
		})
		time.Sleep(260 * time.Millisecond)
		c.net.SetFaults(transport.FaultConfig{})
	}
	return nil
}
