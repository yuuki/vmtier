package config

import (
	"testing"

	"github.com/yuuki/vmtier/internal/archive"
)

func TestArchivePackBlockPolicy(t *testing.T) {
	c := good()
	c.MaxPackBlocks = 4
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Archive(3600000, 7200000).PackLimits.MaxBlocks != 4 {
		t.Fatal("pack block policy not propagated")
	}
	for _, n := range []int{-1, 100001} {
		c.MaxPackBlocks = n
		if err := c.Validate(); err == nil {
			t.Fatalf("invalid block limit %d accepted", n)
		}
	}
}

func TestArchiveNormalizationPolicy(t *testing.T) {
	for value, want := range map[string]archive.Normalization{"": archive.NormalizeLossless, "lossless": archive.NormalizeLossless, "off": archive.NormalizeOff} {
		c := good()
		c.ArchiveNormalization = value
		if err := c.Validate(); err != nil {
			t.Fatalf("%q: %v", value, err)
		}
		if got := c.Archive(3600000, 7200000).Normalization; got != want {
			t.Fatalf("%q selects %d, want %d", value, got, want)
		}
	}
	for _, value := range []string{"on", "LOSSLESS", "lossy", "0"} {
		c := good()
		c.ArchiveNormalization = value
		if err := c.Validate(); err == nil {
			t.Fatalf("invalid normalization %q accepted", value)
		}
	}
}
