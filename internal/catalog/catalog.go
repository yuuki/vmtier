// Package catalog owns publication authority independently from the blob store.
// Repositories preserve append-only publication metadata. Runtime ownership and
// distributed failover require coordination beyond the repository transactions.
package catalog

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/yuuki/vmtier/internal/pack"
)

var ErrConflict = errors.New("catalog generation conflict")
var ErrNotInitialized = errors.New("catalog is not initialized")
var ErrInvalidPublication = errors.New("invalid catalog publication")

type Source struct {
	ID          string `json:"id"`
	Fingerprint string `json:"fingerprint"`
}
type Contract struct {
	CoverageStart int64    `json:"coverage_start_ms"`
	WindowMS      int64    `json:"window_ms"`
	AgeMS         int64    `json:"archive_age_ms"`
	LatenessMS    int64    `json:"lateness_ms"`
	DedupMS       int64    `json:"dedup_ms"`
	Tenants       []string `json:"tenants"`
	Sources       []Source `json:"sources"`
	// ShardedSources tells which of the sources are shards. Without any it is
	// left out, so that such a contract is the same as before there were shards.
	// A release that does not know the field refuses the contract.
	ShardedSources []ShardedSource `json:"sharded_sources,omitempty"`
}

func validID(id string) bool {
	if id == "" || len(id) > 128 || id == "." || id == ".." {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}
func canonicalContract(c Contract) Contract {
	c.Tenants = append([]string(nil), c.Tenants...)
	c.Sources = append([]Source(nil), c.Sources...)
	sort.Strings(c.Tenants)
	sort.Slice(c.Sources, func(i, j int) bool { return c.Sources[i].ID < c.Sources[j].ID })
	c.ShardedSources = append([]ShardedSource(nil), c.ShardedSources...)
	sort.Slice(c.ShardedSources, func(i, j int) bool { return c.ShardedSources[i].ID < c.ShardedSources[j].ID })
	return c
}
func EqualContract(a, b Contract) bool {
	aa, _ := json.Marshal(canonicalContract(a))
	bb, _ := json.Marshal(canonicalContract(b))
	return bytes.Equal(aa, bb)
}
func validateContract(c Contract) error {
	if c.CoverageStart < 0 || c.WindowMS <= 0 || c.CoverageStart%c.WindowMS != 0 || c.DedupMS != 1 || c.LatenessMS < 0 || c.AgeMS <= c.LatenessMS {
		return errors.New("invalid catalog time/dedup/age/lateness contract")
	}
	if len(c.Tenants) < 1 || len(c.Tenants) > 100 || len(c.Sources) < 1 || len(c.Sources) > MaxSources || len(c.Tenants)*len(c.Sources) > MaxStreams {
		return fmt.Errorf("catalog requires 1..100 tenants, 1..%d sources and at most %d streams", MaxSources, MaxStreams)
	}
	if err := validateContractTenants(c.Tenants); err != nil {
		return err
	}
	if err := validateContractSources(c.Sources); err != nil {
		return err
	}
	return validateContractShards(c)
}

func validateContractTenants(list []string) error {
	tenants := make(map[string]bool, len(list))
	for _, s := range list {
		t, e := pack.ParseTenant(s)
		if e != nil || t.String() != s || tenants[s] {
			return errors.New("invalid catalog tenant contract")
		}
		tenants[s] = true
	}
	return nil
}

func validateContractSources(list []Source) error {
	sources := make(map[string]bool, len(list))
	for _, s := range list {
		if !validID(s.ID) || !validHash(s.Fingerprint) || sources[s.ID] {
			return errors.New("invalid catalog source contract")
		}
		sources[s.ID] = true
	}
	return nil
}
func validHash(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, e := hex.DecodeString(s)
	return e == nil
}
func validObjectKey(key, prefix string) bool {
	if !strings.HasPrefix(key, prefix) || len(key) <= len(prefix) || len(key) > 1024 || path.Clean(key) != key || strings.ContainsAny(key, "\\\x00\r\n") {
		return false
	}
	for _, p := range strings.Split(key, "/") {
		if strings.HasPrefix(p, ".") {
			return false
		}
	}
	return true
}
