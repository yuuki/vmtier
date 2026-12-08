package catalog

import (
	"strings"
	"testing"
)

func contract() Contract {
	return Contract{CoverageStart: 100, WindowMS: 100, DedupMS: 1, AgeMS: 1000, LatenessMS: 100, Tenants: []string{"1:2"}, Sources: []Source{{ID: "a", Fingerprint: strings.Repeat("a", 64)}}}
}

func TestValidateContract(t *testing.T) {
	if err := validateContract(contract()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Contract)
	}{
		{"negative origin", func(c *Contract) { c.CoverageStart = -100 }},
		{"unaligned origin", func(c *Contract) { c.CoverageStart = 150 }},
		{"window", func(c *Contract) { c.WindowMS = 0 }},
		{"dedup", func(c *Contract) { c.DedupMS = 0 }},
		{"missing age", func(c *Contract) { c.AgeMS = 0 }},
		{"negative lateness", func(c *Contract) { c.LatenessMS = -1 }},
		{"unsealed age", func(c *Contract) { c.LatenessMS = c.AgeMS }},
		{"no tenant", func(c *Contract) { c.Tenants = nil }},
		{"tenant", func(c *Contract) { c.Tenants = []string{"1"} }},
		{"noncanonical tenant", func(c *Contract) { c.Tenants = []string{"01:2"} }},
		{"duplicate tenant", func(c *Contract) { c.Tenants = append(c.Tenants, "1:2") }},
		{"no source", func(c *Contract) { c.Sources = nil }},
		{"source identity", func(c *Contract) { c.Sources[0].ID = "../other" }},
		{"fingerprint", func(c *Contract) { c.Sources[0].Fingerprint = "short" }},
		{"uppercase fingerprint", func(c *Contract) { c.Sources[0].Fingerprint = strings.Repeat("A", 64) }},
		{"duplicate source", func(c *Contract) { c.Sources = append(c.Sources, c.Sources[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := contract()
			tc.mutate(&c)
			if err := validateContract(c); err == nil {
				t.Fatal("invalid contract accepted")
			}
		})
	}
}

func TestEqualContractIgnoresTenantAndSourceOrder(t *testing.T) {
	a := contract()
	a.Tenants = []string{"1:2", "3:4"}
	a.Sources = append(a.Sources, Source{ID: "b", Fingerprint: strings.Repeat("b", 64)})
	b := contract()
	b.Tenants = []string{"3:4", "1:2"}
	b.Sources = []Source{a.Sources[1], a.Sources[0]}
	if !EqualContract(a, b) {
		t.Fatal("order changed contract equality")
	}
	b.LatenessMS++
	if EqualContract(a, b) {
		t.Fatal("different lateness compared equal")
	}
}
