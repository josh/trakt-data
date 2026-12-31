package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

const Version = "0.1.1"

func since(start time.Time) time.Duration {
	return time.Since(start).Round(time.Millisecond)
}

// marshalJSON indents v without changing any json.RawMessage in it otherwise.
func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	return nil
}

// writeFile replaces path in one step, so a failure never leaves a partial file.
func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err := errors.Join(err, f.Chmod(0o644), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func writeChanged(path string, data []byte) error {
	old, err := os.ReadFile(path)
	if err == nil && bytes.Equal(old, data) {
		return nil
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	slog.Info("writing", "path", path, "bytes", len(data))
	return writeFile(path, data)
}

const usage = `Usage: trakt-data [flags] <command> [flags]

Commands:
  export       export Trakt data as JSON to the output directory
  metrics      write metrics.prom from the exported data
  cache-stats  log the age of the media cache
  prune-cache  delete some old files from the media cache

Flags:
`

type config struct {
	command          string
	traktURL         string
	traktClientID    string
	traktAccessToken string
	outputDir        string
	exclude          pathList
	cacheDir         string
	minAge           string
	limit            string
	dryRun           bool
	verbose          bool
	showVersion      bool
}

func (c config) trakt() trakt {
	return trakt{baseURL: c.traktURL, clientID: c.traktClientID, accessToken: c.traktAccessToken}
}

func (c config) validate() error {
	switch c.command {
	case "export", "metrics":
		if strings.TrimRight(c.traktURL, "/") == defaultTraktURL && (c.traktClientID == "" || c.traktAccessToken == "") {
			return errors.New("TRAKT_CLIENT_ID and TRAKT_ACCESS_TOKEN (-trakt-client-id, -trakt-access-token) are required unless TRAKT_API_URL (-trakt-api-url) points at an authenticating proxy")
		}
		if c.outputDir == "" {
			return errors.New("OUTPUT_DIR (-output-dir) is required")
		}
	case "cache-stats", "prune-cache":
	case "":
		return errors.New("missing command, want export, metrics, cache-stats or prune-cache")
	default:
		return fmt.Errorf("unknown command %q, want export, metrics, cache-stats or prune-cache", c.command)
	}
	if c.dryRun && c.command != "prune-cache" {
		return errors.New("-dry-run only applies to prune-cache")
	}
	return nil
}

// pathList is a flag that can be repeated or hold several paths separated by colons.
type pathList []string

func (l *pathList) String() string { return strings.Join(*l, string(os.PathListSeparator)) }

func (l *pathList) Set(s string) error {
	*l = append(*l, filepath.SplitList(s)...)
	return nil
}

// envFlags is a flag.FlagSet where flags can also be set by an environment
// variable. Flags take precedence over the environment, and env values are
// applied after parsing so -h never prints them as defaults.
type envFlags struct {
	*flag.FlagSet
	env []envFlag
}

type envFlag struct {
	names []string
	env   string
}

func (f *envFlags) string(p *string, name, env, value, usage string) {
	f.StringVar(p, name, value, fmt.Sprintf("%s (env %s)", usage, env))
	f.env = append(f.env, envFlag{names: []string{name}, env: env})
}

func (f *envFlags) bool(p *bool, name, short, env, usage string) {
	if env != "" {
		usage = fmt.Sprintf("%s (env %s)", usage, env)
		f.env = append(f.env, envFlag{names: []string{name, short}, env: env})
	}
	f.BoolVar(p, name, false, usage)
	f.BoolVar(p, short, false, "shorthand for -"+name)
}

// parse accepts flags before, between and after the positional arguments.
func (f *envFlags) parse(args []string, getenv func(string) string) (positional []string, err error) {
	for {
		if err := f.Parse(args); err != nil {
			return nil, err
		}
		if f.NArg() == 0 {
			break
		}
		positional = append(positional, f.Arg(0))
		args = f.Args()[1:]
	}
	set := make(map[string]bool)
	f.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	for _, e := range f.env {
		v := getenv(e.env)
		if v == "" || slices.ContainsFunc(e.names, func(n string) bool { return set[n] }) {
			continue
		}
		if err := f.Set(e.names[0], v); err != nil {
			return nil, fmt.Errorf("invalid %s %q: %w", e.env, v, err)
		}
	}
	return positional, nil
}

func parseConfig(args []string, getenv func(string) string, output io.Writer) (config, error) {
	var cfg config
	f := &envFlags{FlagSet: flag.NewFlagSet("trakt-data", flag.ContinueOnError)}
	f.SetOutput(output)
	f.Usage = func() {
		fmt.Fprint(output, usage)
		f.PrintDefaults()
	}
	f.string(&cfg.traktURL, "trakt-api-url", "TRAKT_API_URL", defaultTraktURL, "Trakt API base URL")
	f.string(&cfg.traktClientID, "trakt-client-id", "TRAKT_CLIENT_ID", "", "Trakt OAuth client ID")
	f.string(&cfg.traktAccessToken, "trakt-access-token", "TRAKT_ACCESS_TOKEN", "", "Trakt API access token")
	f.string(&cfg.outputDir, "output-dir", "OUTPUT_DIR", "", "directory of the exported data")
	f.Var(&cfg.exclude, "exclude", "paths to leave out of the export, separated by colons (env TRAKT_DATA_EXCLUDE)")
	f.env = append(f.env, envFlag{names: []string{"exclude"}, env: "TRAKT_DATA_EXCLUDE"})
	f.StringVar(&cfg.cacheDir, "cache-dir", defaultCacheDir(getenv), "media cache directory")
	f.string(&cfg.minAge, "min-age", "TRAKT_DATA_CACHE_MIN_AGE", "1d", "only prune cache files older than this")
	f.string(&cfg.limit, "limit", "TRAKT_DATA_CACHE_LIMIT", "1%", "number or percentage of cache files to prune")
	f.bool(&cfg.dryRun, "dry-run", "n", "", "show what prune-cache would delete without deleting it")
	f.bool(&cfg.verbose, "verbose", "v", "VERBOSE", "enable verbose logging")
	f.bool(&cfg.showVersion, "version", "V", "", "print version information")
	positional, err := f.parse(args, getenv)
	if err != nil {
		return config{}, err
	}
	if cfg.showVersion {
		return cfg, nil
	}
	if len(positional) > 0 {
		cfg.command, positional = positional[0], positional[1:]
	}
	if len(positional) > 0 {
		return config{}, fmt.Errorf("unexpected arguments: %s", strings.Join(positional, " "))
	}
	return cfg, cfg.validate()
}

func run(ctx context.Context, level *slog.LevelVar) error {
	start := time.Now()
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if cfg.showVersion {
		fmt.Println(Version)
		return nil
	}
	if cfg.verbose {
		level.Set(slog.LevelDebug)
	}

	slog.Info("starting "+cfg.command, "version", Version)
	switch cfg.command {
	case "export":
		err = newExporter(cfg.trakt(), cfg.outputDir, cfg.exclude).run(ctx)
	case "metrics":
		err = writeMetrics(ctx, cfg.trakt(), cfg.outputDir, cfg.cacheDir)
	case "cache-stats":
		err = cacheStats(cfg.cacheDir)
	case "prune-cache":
		var minAge time.Duration
		if minAge, err = parseAge(cfg.minAge); err == nil {
			err = pruneCache(cfg.cacheDir, minAge, cfg.limit, cfg.dryRun)
		}
	}
	if err != nil {
		return fmt.Errorf("%s: %w", cfg.command, err)
	}
	slog.Info("finished "+cfg.command, "duration", since(start))
	return nil
}

func main() {
	level := new(slog.LevelVar)
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, level)
	stop()
	if err != nil {
		slog.Error("trakt-data failed", "err", err)
		os.Exit(1)
	}
}
