package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

type overlapHeader struct {
	Format, VMVersion, PlanSHA256                           string
	Generation, Inventory, NextInventory, LiveSourcesSHA256 string
	Tenant, Source                                          string
	StartMS, EndMS                                          int64
}

func runOverlap(args []string) error {
	fs := flag.NewFlagSet("history-overlap", flag.ContinueOnError)
	file := fs.String("config", "", "final service configuration")
	plan := fs.String("plan", "", "draft history plan")
	save := fs.String("save", "", "new evidence file for the first restore")
	compare := fs.String("compare", "", "saved evidence to compare against the successor")
	closed := fs.Bool("closed", false, "both copies cover this interval closed to late writes")
	h := overlapHeader{Format: "vmtier-overlap-v1", VMVersion: pack.VMVersion}
	fs.StringVar(&h.Generation, "generation", "", "generation before the transition")
	fs.StringVar(&h.Tenant, "tenant", "", "configured tenant")
	fs.StringVar(&h.Source, "source", "", "logical source ID")
	fs.Int64Var(&h.StartMS, "start", 0, "inclusive epoch milliseconds")
	fs.Int64Var(&h.EndMS, "end", 0, "exclusive epoch milliseconds")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || !*closed || (*save == "") == (*compare == "") {
		return errors.New("require -closed and exactly one of -save or -compare")
	}
	c, err := config.Read(*file)
	if err != nil {
		return err
	}
	cfg, err := h.selectSource(c, *plan, *compare != "")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.ArchiveTimeout())
	defer cancel()
	header, err := json.Marshal(h)
	if err != nil {
		return err
	}
	hash := sha256.New()
	generate := func(emit func(string) error) error {
		record := func(line string) error {
			fmt.Fprintln(hash, line)
			return emit(line)
		}
		if err := record(string(header)); err != nil {
			return fmt.Errorf("overlap identity: %w", err)
		}
		if err := cfg.ReadOverlap(ctx, h.Tenant, h.Source, h.StartMS, h.EndMS, record); err != nil {
			return err
		}
		return emit(fmt.Sprintf("sha256 %x", hash.Sum(nil)))
	}
	if *save != "" {
		err = saveOverlap(*save, generate)
	} else {
		err = compareOverlap(*compare, generate)
	}
	if err != nil {
		return fmt.Errorf("generation %q tenant %q source %q [%d,%d): %w", h.Generation, h.Tenant, h.Source, h.StartMS, h.EndMS, err)
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		overlapHeader
		Matched bool
		SHA256  string
	}{h, *compare != "", fmt.Sprintf("%x", hash.Sum(nil))})
}

func (h *overlapHeader) selectSource(c *config.Config, path string, second bool) (archive.Config, error) {
	var j historyJob
	p, digest, err := loadHistoryPlan(c, path)
	if err != nil {
		return archive.Config{}, err
	}
	if err = p.validate(c, h.Generation, &j, false); err != nil {
		return archive.Config{}, err
	}
	i := slices.IndexFunc(p.Generations, func(g historyGeneration) bool { return g.ID == h.Generation })
	g := p.Generations[i]
	if h.StartMS <= 0 || h.StartMS >= g.End || h.EndMS <= g.End {
		return archive.Config{}, errors.New("overlap must straddle the generation end")
	}
	h.PlanSHA256, h.Inventory = digest, g.Inventory
	if i+1 < len(p.Generations) {
		next := p.Generations[i+1]
		if next.Inventory == g.Inventory {
			return archive.Config{}, errors.New("adjacent restores require distinct inventories")
		}
		h.NextInventory = next.Inventory
		if second {
			err = p.validate(c, next.ID, &j, false)
		}
	} else {
		live, marshalErr := json.Marshal(c.Sources)
		if marshalErr != nil {
			return archive.Config{}, marshalErr
		}
		h.LiveSourcesSHA256 = pack.Sum(live)
		if second {
			j.restored = c.Archive(g.Start, g.End)
		}
	}
	return j.restored, err
}

type overlapStream func(func(string) error) error

func saveOverlap(path string, generate overlapStream) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600) // #nosec G304 -- operator-selected new file
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	err = generate(func(line string) error { _, e := fmt.Fprintln(w, line); return e })
	if err == nil {
		err = w.Flush()
	}
	return errors.Join(err, f.Close())
}

func compareOverlap(path string, generate overlapStream) error {
	f, err := os.Open(path) // #nosec G304 -- operator-supplied evidence
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	// Bound even corrupt input by the regenerated record length.
	var buf []byte
	err = generate(func(line string) error {
		if cap(buf) <= len(line) {
			buf = make([]byte, len(line)+1)
		}
		n, e := io.ReadFull(r, buf[:len(line)+1])
		if e != nil {
			return fmt.Errorf("incomplete evidence at %q: %w", line, e)
		}
		if string(buf[:n-1]) != line || buf[n-1] != '\n' {
			// Include enough of a longer saved record to identify a missing series.
			saved := buf[:n]
			if cut := bytes.IndexByte(saved, '\n'); cut >= 0 {
				saved = saved[:cut]
			} else {
				tail, _ := r.ReadSlice('\n')
				saved = append(saved, tail...)
			}
			return fmt.Errorf("overlap mismatch: saved %q, current %q", saved, line)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err = r.ReadByte(); !errors.Is(err, io.EOF) {
		return errors.New("trailing or unreadable overlap evidence")
	}
	return nil
}
