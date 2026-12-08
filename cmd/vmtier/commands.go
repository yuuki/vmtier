package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

// A command is one entry of the two-level command table (ADR 0016). Its name
// is what follows "vmtier": one word, or a group and a word.
type command struct {
	name, flags, summary string
	run                  func(name string, args []string) error
}

var commands []command

// The table is filled in init because the commands print it in their usage.
func init() {
	commands = []command{
		{"serve", "-config FILE [-listen ADDR] [-http ADDR]", "run the archive scheduler and the read RPC", prefixed(runServeCommand)},
		{"compact", "-config FILE [-window D] [-min-age D] [-max-spans N]", "compact published windows into wider spans", prefixed(runCompactCommand)},
		{"preflight", "-config FILE -start MS -end MS [-tenant T] [-source S]", "verify one source window without publication", prefixed(runPreflightCommand)},
		{"status", "-config FILE", "print the catalog status", runStatus},
		{"plan", "-config FILE -tenant T -start MS -end MS [-max-windows N] [-max-packs N]", "print a bounded query plan", runPlan},
		{"verify", "-config FILE", "read and check every referenced object (full scrub)", runVerifyCommand},
		{"catalog init", "-config FILE", "create the configured catalog", runCatalogInit},
		{"catalog upgrade", "-config FILE", "upgrade the catalog schema", runCatalogUpgrade},
		{"catalog add-streams", "-config FILE", "add the configuration's new tenants and sources", prefixed(runAddStreams)},
		{"catalog backup", "-config FILE -out DIR", "back up a stopped SQLite catalog", runCatalogBackup},
		{"catalog restore", "-config FILE -backup DIR", "restore a backup as the configured new SQLite catalog", runCatalogRestore},
		{"catalog import", "-config FILE -from DIR -from-id ID [-timeout D]", "import a stopped catalog into the configured new catalog", runCatalogImport},
		{"legacy init", "-path DIR -id ID", "create a JSON v2 catalog", runLegacyInit},
		{"legacy catalog-server", "-path DIR -id ID [-http ADDR]", "run the JSON v2 catalog HTTP authority", runLegacyCatalogServer},
		{"legacy archive", "-config FILE [-start MS -end MS]", "run one JSON v2 archive pass", runLegacyArchive},
		{"legacy gateway", "-config FILE [-listen ADDR] [-http ADDR]", "run the JSON v2 read RPC", runLegacyGateway},
		{"version", "", "print the build, schema and VM versions", runVersion},
	}
}

func runVersion(name string, args []string) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("version takes no arguments")
	}
	writeVersion(os.Stdout, currentBuild())
	return nil
}

var commandGroups = []string{"catalog", "legacy"}

// replacedCommands maps the one-level names from before ADR 0016, which no
// longer exist, to what replaces them. It only improves the error message.
var replacedCommands = map[string]string{
	"inspect":                 "status",
	"archive":                 "legacy archive",
	"gateway":                 "legacy gateway",
	"catalog-init":            "catalog init (legacy init for JSON v2)",
	"catalog-inspect":         "status (plan for a query plan)",
	"catalog-upgrade":         "catalog upgrade",
	"catalog-backup":          "catalog backup",
	"catalog-restore":         "catalog restore",
	"catalog-import":          "catalog import",
	"catalog-import-postgres": "catalog import",
	"catalog-add-streams":     "catalog add-streams",
}

// helpOutput receives the usage that -h requests.
var helpOutput io.Writer = os.Stdout

func isHelp(arg string) bool {
	return arg == "-h" || arg == "-help" || arg == "--help" || arg == "help"
}

// prefixed adapts a function that expects its command name as args[0].
func prefixed(run func(args []string) error) func(string, []string) error {
	return func(name string, args []string) error {
		return run(append([]string{name}, args...))
	}
}

// writeUsage lists the commands with their flags, or with a group only the
// group's commands.
func writeUsage(w io.Writer, group string) {
	fmt.Fprintf(w, "usage: vmtier %sCOMMAND [flags]\n", group)
	for _, c := range commands {
		if strings.HasPrefix(c.name, group) {
			fmt.Fprintf(w, "\n  %s\n      %s\n", commandUsage(c.name), c.summary)
		}
	}
	fmt.Fprintf(w, "\nvmtier %sCOMMAND -h describes the flags of a command.\n", group)
}

// commandUsage returns a command's name followed by its flags.
func commandUsage(name string) string {
	for _, c := range commands {
		if c.name == name && c.flags != "" {
			return name + " " + c.flags
		}
	}
	return name
}

func commandNames() string {
	names := make([]string, len(commands))
	for i, c := range commands {
		names[i] = c.name
	}
	return strings.Join(names, ", ")
}

// parseFlags parses a command's flags. For -h it prints the usage to
// helpOutput and returns flag.ErrHelp, which main does not treat as a failure.
func parseFlags(fs *flag.FlagSet, args []string) error {
	fs.SetOutput(io.Discard)
	err := fs.Parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(helpOutput, "usage: vmtier %s\n", commandUsage(fs.Name()))
		fs.SetOutput(helpOutput)
		fs.PrintDefaults()
	}
	return err
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("missing command; vmtier -h lists the commands: " + commandNames())
	}
	if isHelp(args[0]) {
		writeUsage(helpOutput, "")
		return flag.ErrHelp
	}
	name, rest := args[0], args[1:]
	for _, group := range commandGroups {
		if name != group {
			continue
		}
		if len(rest) == 0 {
			return fmt.Errorf("%s requires a subcommand; vmtier %s -h lists them", group, group)
		}
		if isHelp(rest[0]) {
			writeUsage(helpOutput, group+" ")
			return flag.ErrHelp
		}
		if strings.HasPrefix(rest[0], "-") {
			hint := ""
			if group == "catalog" {
				hint = "; the JSON v2 authority is vmtier legacy catalog-server"
			}
			return fmt.Errorf("%s requires a subcommand before its flags; vmtier %s -h lists them%s", group, group, hint)
		}
		name, rest = group+" "+rest[0], rest[1:]
	}
	for _, c := range commands {
		if c.name == name {
			return c.run(name, rest)
		}
	}
	if replacement, ok := replacedCommands[name]; ok {
		return fmt.Errorf("%s was replaced by vmtier %s", name, replacement)
	}
	return fmt.Errorf("unknown command %q; commands: %s", name, commandNames())
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// configFlags starts the flag set of a command that names its catalog by
// -config FILE.
func configFlags(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	return fs, fs.String("config", "", "JSON configuration; its catalog section names the catalog")
}

func readConfigFlags(fs *flag.FlagSet, file *string, args []string) (*config.Config, error) {
	if err := parseFlags(fs, args); err != nil {
		return nil, err
	}
	if fs.NArg() != 0 || *file == "" {
		return nil, fmt.Errorf("%s requires -config FILE and no positional arguments", fs.Name())
	}
	return config.Read(*file)
}

// errBackend reports a command that the configured catalog type does not support.
func errBackend(name string, c *config.Config, supported string) error {
	return fmt.Errorf("%s does not support catalog.type=%s; it requires %s", name, c.Catalog.Type, supported)
}

// openStoredCatalog opens the SQLite or PostgreSQL catalog that c names,
// without comparing the stored contract with c.
func openStoredCatalog(name string, c *config.Config) (context.Context, context.CancelFunc, catalog.Repository, error) {
	if c.Catalog.Type != "sqlite" && c.Catalog.Type != "postgres" {
		return nil, nil, nil, errBackend(name, c, "sqlite or postgres")
	}
	ctx, stop := signalContext()
	// A SQLite open checks the whole database file and has no deadline, as in
	// serve; an online PostgreSQL read is bounded.
	cancel := context.CancelFunc(func() {})
	if c.Catalog.Type == "postgres" {
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
	}
	db, err := openCatalogForStreams(ctx, c)
	if err != nil {
		cancel()
		stop()
		return nil, nil, nil, err
	}
	return ctx, func() { db.Close(); cancel(); stop() }, db, nil
}

// runStatus prints the stored catalog status. It prints before it compares
// the status with the configuration, so that a mismatch can be diagnosed.
func runStatus(name string, args []string) error {
	fs, file := configFlags(name)
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	if c.Catalog.Type != "sqlite" && c.Catalog.Type != "postgres" {
		return runConfiguredOperation("inspect", c, configuredOptions{})
	}
	ctx, closeCatalog, db, err := openStoredCatalog(name, c)
	if err != nil {
		return err
	}
	defer closeCatalog()
	if err := printCatalogStatus(ctx, db); err != nil {
		return err
	}
	if err := validateConfiguredRepository(ctx, c, db); err != nil {
		return fmt.Errorf("the configuration does not match the catalog: %w", err)
	}
	return nil
}

func runVerifyCommand(name string, args []string) error {
	fs, file := configFlags(name)
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	return runConfiguredOperation("verify", c, configuredOptions{})
}

func runPlan(name string, args []string) error {
	fs, file := configFlags(name)
	var q planQuery
	fs.StringVar(&q.tenant, "tenant", "", "tenant of the query plan")
	fs.Int64Var(&q.start, "start", 0, "inclusive epoch milliseconds")
	fs.Int64Var(&q.end, "end", 0, "exclusive epoch milliseconds")
	fs.IntVar(&q.maxWindows, "max-windows", 0, "window cap (zero uses the repository default)")
	fs.IntVar(&q.maxPacks, "max-packs", 0, "pack cap (zero uses the repository default)")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	if q.tenant == "" {
		return errors.New("plan requires -tenant, -start and -end")
	}
	if err := q.validate(); err != nil {
		return err
	}
	ctx, closeCatalog, db, err := openStoredCatalog(name, c)
	if err != nil {
		return err
	}
	defer closeCatalog()
	return inspectRepository(ctx, db, q)
}

func runCatalogInit(name string, args []string) error {
	fs, file := configFlags(name)
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()
	switch c.Catalog.Type {
	case "sqlite":
		return initializeSQLite(ctx, c, c.Catalog.Path, c.Catalog.ID)
	case "postgres":
		return initializePostgres(ctx, c)
	}
	return errBackend(name, c, "sqlite or postgres (vmtier legacy init creates a JSON v2 catalog)")
}

func runCatalogUpgrade(name string, args []string) error {
	fs, file := configFlags(name)
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()
	switch c.Catalog.Type {
	case "sqlite":
		return upgradeSQLite(ctx, c.Catalog.Path, c.Catalog.ID)
	case "postgres":
		return upgradePostgres(ctx, c)
	}
	return errBackend(name, c, "sqlite or postgres")
}

func runCatalogBackup(name string, args []string) error {
	fs, file := configFlags(name)
	out := fs.String("out", "", "fresh backup directory")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	if c.Catalog.Type != "sqlite" {
		return errBackend(name, c, "sqlite (PostgreSQL uses its native backup and PITR tooling)")
	}
	if *out == "" {
		return errors.New("catalog backup requires -out DIR")
	}
	ctx, stop := signalContext()
	defer stop()
	return backupSQLite(ctx, c.Catalog.Path, c.Catalog.ID, *out)
}

func runCatalogRestore(name string, args []string) error {
	fs, file := configFlags(name)
	backup := fs.String("backup", "", "backup directory")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	if c.Catalog.Type != "sqlite" {
		return errBackend(name, c, "sqlite (PostgreSQL uses its native backup and PITR tooling)")
	}
	if *backup == "" {
		return errors.New("catalog restore requires -backup DIR")
	}
	// The restored catalog keeps the backup's contract and blob locator, so a
	// configuration that differs could never open what this command creates.
	saved, err := catalog.SQLiteBackupStatus(*backup)
	if err != nil {
		return err
	}
	if err := validateConfiguredStatus(c, saved); err != nil {
		return fmt.Errorf("the configuration does not match the backup: %w", err)
	}
	ctx, stop := signalContext()
	defer stop()
	return restoreSQLite(ctx, *backup, c.Catalog.Path, c.Catalog.ID)
}

// runCatalogImport imports a stopped catalog into the new catalog of the
// configuration: a JSON v2 directory into SQLite, or a SQLite directory into
// PostgreSQL.
func runCatalogImport(name string, args []string) error {
	fs, file := configFlags(name)
	opt := postgresImportOptions{}
	fs.StringVar(&opt.from, "from", "", "stopped source catalog directory (JSON v2 for a SQLite destination, SQLite for PostgreSQL)")
	fs.StringVar(&opt.sourceID, "from-id", "", "catalog ID of the source")
	fs.DurationVar(&opt.timeout, "timeout", 30*time.Minute, "maximum import duration to PostgreSQL (positive, at most 24h)")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	if opt.from == "" || opt.sourceID == "" {
		return errors.New("catalog import requires -from DIR and -from-id ID")
	}
	if opt.sourceID == c.Catalog.ID {
		return errors.New("catalog import requires a new catalog ID in the configuration")
	}
	timeoutSet := false
	fs.Visit(func(f *flag.Flag) { timeoutSet = timeoutSet || f.Name == "timeout" })
	switch c.Catalog.Type {
	case "sqlite":
		if timeoutSet {
			return errors.New("catalog import -timeout applies only to a PostgreSQL destination")
		}
		ctx, stop := signalContext()
		defer stop()
		return importSQLite(ctx, c, opt.from, opt.sourceID, c.Catalog.Path, c.Catalog.ID)
	case "postgres":
		if err := validateImportTimeout(opt.timeout); err != nil {
			return err
		}
		return importPostgres(c, opt)
	}
	return errBackend(name, c, "sqlite or postgres")
}

func legacyCatalogFlags(name string, args []string, server bool) (catalogOptions, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	var opt catalogOptions
	fs.StringVar(&opt.path, "path", "", "persistent local catalog directory")
	fs.StringVar(&opt.id, "id", "", "pinned catalog identity")
	if server {
		fs.StringVar(&opt.addr, "http", "127.0.0.1:8491", "catalog API listener (trusted network)")
	}
	if err := parseFlags(fs, args); err != nil {
		return opt, err
	}
	if fs.NArg() != 0 || opt.path == "" || opt.id == "" {
		return opt, fmt.Errorf("%s requires -path DIR and -id ID, with no positional arguments", name)
	}
	return opt, nil
}

func runLegacyInit(name string, args []string) error {
	opt, err := legacyCatalogFlags(name, args, false)
	if err != nil {
		return err
	}
	return runJSONCatalog(true, opt)
}

func runLegacyCatalogServer(name string, args []string) error {
	opt, err := legacyCatalogFlags(name, args, true)
	if err != nil {
		return err
	}
	return runJSONCatalog(false, opt)
}

func runLegacyArchive(name string, args []string) error {
	fs, file := configFlags(name)
	var opt configuredOptions
	fs.Int64Var(&opt.start, "start", 0, "inclusive epoch milliseconds")
	fs.Int64Var(&opt.end, "end", 0, "exclusive epoch milliseconds")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	return runConfiguredOperation("archive", c, opt)
}

func runLegacyGateway(name string, args []string) error {
	fs, file := configFlags(name)
	var opt configuredOptions
	fs.StringVar(&opt.listen, "listen", "127.0.0.1:8489", "trusted vmselect RPC listener")
	fs.StringVar(&opt.httpAddr, "http", "127.0.0.1:8490", "health and metrics listener")
	c, err := readConfigFlags(fs, file, args)
	if err != nil {
		return err
	}
	return runConfiguredOperation("gateway", c, opt)
}
