package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/objectstore"
)

func TestPublicationAllowance(t *testing.T) {
	// The base policy has R = 24h, H = 2h, safety margin 2h and window 1h, so
	// the allowance must stay below 19h.
	for value, valid := range map[string]bool{
		"": true, "0s": true, "90m": true, "18h59m59.999s": true,
		"19h": false, "30h": false, "-1s": false, "1ns": false, "x": false, "2562047h": false,
	} {
		c := good()
		c.PublicationAllowance = value
		if err := c.Validate(); (err == nil) != valid {
			t.Fatalf("publication_allowance %q: %v", value, err)
		}
	}
	c := good()
	c.PublicationAllowance = "90m"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	var store objectstore.BlobStore
	r, err := c.RepositoryReader(store, nil)
	if err != nil || r.Allowance != 90*time.Minute {
		t.Fatalf("reader allowance %v: %v", r.Allowance, err)
	}
	// The configuration file sets it, and an error names it.
	var parsed Config
	if err := json.Unmarshal([]byte(`{"publication_allowance":"90m"}`), &parsed); err != nil || parsed.PublicationAllowance != "90m" {
		t.Fatalf("parsed %q: %v", parsed.PublicationAllowance, err)
	}
	broken := good()
	broken.PublicationAllowance = "1d"
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "publication_allowance") {
		t.Fatalf("the error does not name the setting: %v", err)
	}
	// Only readers use it: the immutable contract stays the same.
	without := good()
	if err := without.Validate(); err != nil {
		t.Fatal(err)
	}
	if a, b := c.ArchiveContract(), without.ArchiveContract(); a.AgeMS != b.AgeMS || a.WindowMS != b.WindowMS || a.LatenessMS != b.LatenessMS {
		t.Fatal("the allowance changed the catalog contract")
	}
}
