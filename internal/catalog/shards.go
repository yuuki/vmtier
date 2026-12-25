package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync/atomic"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	// MaxSources bounds the sources of a contract, each shard counted as one.
	MaxSources = 1024
	// MaxStreams bounds the pairs of a tenant and a source of a contract.
	MaxStreams = 10_000
	// MaxShardSelectorBytes leaves room for the conditions that divide the
	// series of a shard into groups.
	MaxShardSelectorBytes = seriesgroup.MaxSelectorBytes / 2
	// maxContractBytes is the size up to which both backends read a contract.
	maxContractBytes = 1 << 20
)

// ShardedSource declares that some sources of a contract are the shards of one
// source of series (ADR 0039). The leaves of the tree are the shards, in the
// order of seriesgroup.Node.Groups. They share the URL.
type ShardedSource struct {
	ID             string            `json:"id"`
	URLFingerprint string            `json:"url_fingerprint"`
	Tree           *seriesgroup.Node `json:"tree"`
}

// Shard is one shard of a source: a source of the contract, and the series that
// it has.
type Shard struct {
	Source
	Group seriesgroup.Group
}

// Shards returns the shards of the source. The fingerprint of each covers the
// URL, the whole tree and the position of the shard. So two contracts that
// agree on the fingerprint of one shard divide the source in the same way.
func (s ShardedSource) Shards() ([]Shard, error) {
	if !validID(s.ID) || !validHash(s.URLFingerprint) {
		return nil, errors.New("invalid ID or URL fingerprint of a sharded source")
	}
	groups, err := s.Tree.GroupsWithin(MaxShardSelectorBytes)
	if err != nil {
		return nil, fmt.Errorf("shards of source %s: %w", s.ID, err)
	}
	if len(groups) < 2 || len(groups) > MaxSources {
		return nil, fmt.Errorf("source %s has %d shards; a sharded source has 2..%d", s.ID, len(groups), MaxSources)
	}
	tree, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	sum := pack.Sum(tree)
	shards := make([]Shard, len(groups))
	for i, group := range groups {
		shards[i] = Shard{Source{ID: ShardID(s.ID, i), Fingerprint: pack.Sum(fmt.Appendf(nil, "shard %d of %d of %s", i, len(groups), sum))}, group}
	}
	return shards, nil
}

// ShardID returns the ID of one shard of a source.
func ShardID(source string, i int) string { return fmt.Sprintf("%s.%04d", source, i) }

// validateContractShards requires that the sources of a contract include
// exactly the shards of each sharded source, and that no source has the series
// of another one a second time.
func validateContractShards(c Contract) error {
	if len(c.ShardedSources) == 0 {
		return nil
	}
	if encoded, err := json.Marshal(c); err != nil {
		return err
	} else if len(encoded) > maxContractBytes {
		return fmt.Errorf("the contract with its shards has %d bytes; the limit is %d", len(encoded), maxContractBytes)
	}
	fingerprints := make(map[string]string, len(c.Sources))
	urls := make(map[string]bool, len(c.Sources))
	for _, s := range c.Sources {
		fingerprints[s.ID], urls[s.Fingerprint] = s.Fingerprint, true
	}
	seen := map[string]bool{}
	for _, s := range c.ShardedSources {
		shards, err := s.Shards()
		if err != nil {
			return err
		}
		if seen[s.ID] || urls[s.URLFingerprint] {
			return fmt.Errorf("source %s is declared twice", s.ID)
		}
		seen[s.ID], urls[s.URLFingerprint] = true, true
		for _, shard := range shards {
			if fingerprints[shard.ID] != shard.Fingerprint {
				return fmt.Errorf("the contract lacks shard %s or has it with another tree", shard.ID)
			}
		}
	}
	return nil
}

// decodedContract is the stored contract that was validated last. Every query
// reads the contract, which almost never changes, and the check of 256 shards
// takes about 10 ms.
var decodedContract atomic.Pointer[struct {
	encoded  string
	contract Contract
}]

// decodeContract decodes and validates a stored contract.
func decodeContract(encoded []byte) (Contract, error) {
	if last := decodedContract.Load(); last != nil && last.encoded == string(encoded) {
		return cloneContract(last.contract), nil
	}
	var c Contract
	if err := decodeStrictJSON(encoded, &c); err != nil {
		return c, err
	}
	if err := validateContract(c); err != nil {
		return c, err
	}
	decodedContract.Store(&struct {
		encoded  string
		contract Contract
	}{string(encoded), cloneContract(c)})
	return c, nil
}

// cloneContract copies everything but the trees, which nothing modifies.
func cloneContract(c Contract) Contract {
	c.Tenants, c.Sources, c.ShardedSources = slices.Clone(c.Tenants), slices.Clone(c.Sources), slices.Clone(c.ShardedSources)
	return c
}

// coversShards reports whether every sharded source of configured is in stored
// with the same tree, and whether configured has all shards of a source or none.
// It is part of every query, so it does not derive the shards again.
func coversShards(stored, configured Contract) bool {
	ids := make(map[string]bool, len(configured.Sources))
	for _, s := range configured.Sources {
		ids[s.ID] = true
	}
	for _, want := range configured.ShardedSources {
		if !slices.ContainsFunc(stored.ShardedSources, func(s ShardedSource) bool { return reflect.DeepEqual(s, want) }) {
			return false
		}
	}
	for _, s := range stored.ShardedSources {
		declared := slices.ContainsFunc(configured.ShardedSources, func(c ShardedSource) bool { return c.ID == s.ID })
		for i := range s.Tree.Leaves() {
			if ids[ShardID(s.ID, i)] != declared {
				return false
			}
		}
	}
	return true
}

// selectedSources returns the sources of the contract that a selection reads,
// in the order of the contract. It leaves out only shards without a series that
// the query of the selection can match.
func (c Contract) selectedSources(sel Selection) []Source {
	out := map[string]bool{}
	if len(sel.Query) > 0 {
		for _, s := range c.ShardedSources {
			for i, held := range s.Tree.MayHold(sel.Query) {
				out[ShardID(s.ID, i)] = !held
			}
		}
	}
	var selected []Source
	for _, s := range c.Sources {
		if !out[s.ID] && (sel.SourceID == "" || sel.SourceID == s.ID) {
			selected = append(selected, s)
		}
	}
	return selected
}
