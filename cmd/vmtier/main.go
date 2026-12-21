package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/vmselectapi"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	err := run(os.Args[1:])
	// A request for help has printed the usage and is not a failure.
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("vmtier failed", "error", err)
		os.Exit(1)
	}
}

// runConfiguredOperation runs the offline SQLite or the online PostgreSQL
// form of inspect or verify on the configured catalog.
func runConfiguredOperation(operation string, c *config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if c.Catalog.Type == "postgres" {
		return runPostgresMaintenance(ctx, operation, c)
	}
	return runSQLiteOffline(ctx, operation, c)
}

// verifyPackData fetches a pack payload, verifies its length and SHA-256
// against idx, and decodes every block.
func verifyPackData(ctx context.Context, blobs objectstore.BlobStore, dataKey string, idx *pack.Index) error {
	data, err := objectstore.GetAtMost(ctx, blobs, dataKey, idx.Size)
	if err != nil {
		return err
	}
	if int64(len(data)) != idx.Size || pack.Sum(data) != idx.SHA256 {
		return errors.New("pack size/checksum mismatch")
	}
	return loadPackBlocks(idx, data)
}

// loadPackBlocks decodes every block of a verified pack, which checks each
// block's checksum and payload.
func loadPackBlocks(idx *pack.Index, data []byte) error {
	for i, series := range idx.Series {
		for j, b := range series.Blocks {
			if _, e := pack.LoadBlock(idx, i, j, data[b.Offset:b.Offset+b.Length]); e != nil {
				return e
			}
		}
	}
	return nil
}

func newRPCServer(listen string, api *gateway.API) (*vmselectapi.Server, error) {
	return vmselectapi.NewServer(listen, api, vmselectapi.Limits{
		MaxConcurrentRequests:         8,
		MaxQueueDuration:              0,
		MaxQueueDurationFlagName:      "vmtier queue timeout",
		MaxConcurrentRequestsFlagName: "vmtier concurrency",
	}, false)
}

func writeCoreQueryMetrics(w io.Writer, reader *cold.Reader, api *gateway.API) {
	fmt.Fprintf(w, "vmtier_query_requests_total %d\nvmtier_query_errors_total %d\nvmtier_blocks_total %d\nvmtier_cache_hits_total %d\nvmtier_cache_misses_total %d\n", api.Requests.Load(), api.Errors.Load(), api.Blocks.Load(), reader.CacheHits.Load(), reader.CacheMisses.Load())
	rpcs := api.RPCStats()
	for i, name := range gateway.RPCs {
		fmt.Fprintf(w, "vmtier_query_rpc_requests_total{rpc=%q} %d\nvmtier_query_rpc_errors_total{rpc=%q} %d\n", name, rpcs[i].Requests, name, rpcs[i].Errors)
		rpcs[i].Duration.Write(w, "vmtier_query_duration_seconds", fmt.Sprintf("rpc=%q", name))
	}
	refused := api.UnsupportedRPCCalls()
	for i, name := range gateway.UnsupportedRPCs {
		fmt.Fprintf(w, "vmtier_query_unsupported_rpc_requests_total{rpc=%q} %d\n", name, refused[i])
	}
}
