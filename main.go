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
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

const Version = "0.3.0"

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

const usage = `Usage: trakt-export [flags]

Export Trakt data as JSON to the output directory.

Flags:
`

type config struct {
	traktURL         string
	traktClientID    string
	traktAccessToken string
	outputDir        string
	exclude          patternList
	verbose          bool
	showVersion      bool
}

func (c config) trakt() trakt {
	return trakt{baseURL: c.traktURL, clientID: c.traktClientID, accessToken: c.traktAccessToken}
}

func (c config) validate() error {
	if strings.TrimRight(c.traktURL, "/") == defaultTraktURL && (c.traktClientID == "" || c.traktAccessToken == "") {
		return errors.New("TRAKT_CLIENT_ID and TRAKT_ACCESS_TOKEN (-trakt-client-id, -trakt-access-token) are required unless TRAKT_API_URL (-trakt-api-url) points at an authenticating proxy")
	}
	if c.outputDir == "" {
		return errors.New("OUTPUT_DIR (-output-dir) is required")
	}
	return nil
}

// patternList is a flag that can be repeated or hold several file name patterns
// separated by colons.
type patternList []string

func (l *patternList) String() string { return strings.Join(*l, ":") }

func (l *patternList) Set(s string) error {
	for pattern := range strings.SplitSeq(s, ":") {
		if _, err := path.Match(pattern, ""); err != nil {
			return fmt.Errorf("%q: %w", pattern, err)
		}
		*l = append(*l, pattern)
	}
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

func (f *envFlags) parse(args []string, getenv func(string) string) error {
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(f.Args(), " "))
	}
	set := make(map[string]bool)
	f.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	for _, e := range f.env {
		v := getenv(e.env)
		if v == "" || slices.ContainsFunc(e.names, func(n string) bool { return set[n] }) {
			continue
		}
		if err := f.Set(e.names[0], v); err != nil {
			return fmt.Errorf("invalid %s %q: %w", e.env, v, err)
		}
	}
	return nil
}

func parseConfig(args []string, getenv func(string) string, output io.Writer) (config, error) {
	var cfg config
	f := &envFlags{FlagSet: flag.NewFlagSet("trakt-export", flag.ContinueOnError)}
	f.SetOutput(output)
	f.Usage = func() {
		fmt.Fprint(output, usage)
		f.PrintDefaults()
	}
	f.string(&cfg.traktURL, "trakt-api-url", "TRAKT_API_URL", defaultTraktURL, "Trakt API base URL")
	f.string(&cfg.traktClientID, "trakt-client-id", "TRAKT_CLIENT_ID", "", "Trakt OAuth client ID")
	f.string(&cfg.traktAccessToken, "trakt-access-token", "TRAKT_ACCESS_TOKEN", "", "Trakt API access token")
	f.string(&cfg.outputDir, "output-dir", "OUTPUT_DIR", "", "directory of the exported data")
	f.Var(&cfg.exclude, "exclude", "files to leave out of the export, as patterns separated by colons (env TRAKT_DATA_EXCLUDE)")
	f.env = append(f.env, envFlag{names: []string{"exclude"}, env: "TRAKT_DATA_EXCLUDE"})
	f.bool(&cfg.verbose, "verbose", "v", "VERBOSE", "enable verbose logging")
	f.bool(&cfg.showVersion, "version", "V", "", "print version information")
	if err := f.parse(args, getenv); err != nil {
		return config{}, err
	}
	if cfg.showVersion {
		return cfg, nil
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

	slog.Info("starting export", "version", Version)
	e := exporter{trakt: cfg.trakt(), dir: cfg.outputDir, exclude: cfg.exclude}
	if err := e.run(ctx); err != nil {
		return err
	}
	slog.Info("finished export", "duration", since(start))
	return nil
}

func main() {
	level := new(slog.LevelVar)
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, level)
	stop()
	if err != nil {
		slog.Error("trakt-export failed", "err", err)
		os.Exit(1)
	}
}
