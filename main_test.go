package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func mapEnv(env map[string]string) func(string) string {
	return func(k string) string { return env[k] }
}

func TestMarshalJSON(t *testing.T) {
	raw := []json.RawMessage{json.RawMessage(`{"z":"Shōgun & <b>","a":8.846062660217285,"none":[],"obj":{},"n":null}`)}
	got, err := marshalJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := `[
  {
    "z": "Shōgun & <b>",
    "a": 8.846062660217285,
    "none": [],
    "obj": {},
    "n": null
  }
]
`
	if string(got) != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestWriteChanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a", "b.json")
	if err := writeChanged(path, []byte("one")); err != nil {
		t.Fatal(err)
	}
	old := time.Unix(1000, 0)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	if err := writeChanged(path, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || !info.ModTime().Equal(old) {
		t.Errorf("unchanged file was written again: %v, %v", info, err)
	}
	if err := writeChanged(path, []byte("two")); err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(path); string(data) != "two" {
		t.Errorf("got %q", data)
	}
}

func TestExcluded(t *testing.T) {
	e := exporter{exclude: []string{"", "comments-*", "user-settings.json"}}
	tests := map[string]bool{
		"comments-movies.json": true,
		"user-settings.json":   true,
		"user-profile.json":    false,
		"likes-comments.json":  false,
	}
	for name, want := range tests {
		if got := e.excluded(name); got != want {
			t.Errorf("excluded(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestExportNames compares the files with those in the export that Trakt
// offers for download, where long lists are split into numbered files.
func TestExportNames(t *testing.T) {
	want := strings.Fields(`
		collection-episodes collection-movies collection-shows
		comments-episodes comments-lists comments-movies comments-seasons comments-shows
		hidden-calendar hidden-progress-collected hidden-progress-watched
		hidden-progress-watched-reset hidden-recommendations
		likes-comments likes-lists
		lists-collaborations lists-favorites lists-list-1-two lists-lists lists-watchlist
		network-followers network-followers-requests network-following network-friends
		notes-activities notes-collection_items notes-episodes notes-movies
		notes-people notes-ratings notes-seasons notes-shows
		ratings-episodes ratings-movies ratings-seasons ratings-shows
		user-last-activities user-profile user-settings user-stats
		watched-history watched-movies watched-playback watched-shows
	`)
	list := parseJSON[traktList](t, `{"ids": {"trakt": 1, "slug": "two"}}`)
	names := []string{activitiesName, profileName, settingsName, statsName, history.name, lists.name, list.name()}
	for _, x := range exports {
		names = append(names, x.name)
	}
	for i, name := range names {
		names[i] = strings.TrimSuffix(name, ".json")
	}
	slices.Sort(names)
	slices.Sort(want)
	if !slices.Equal(names, want) {
		t.Errorf("got %v, want %v", names, want)
	}
}

func TestMaskToken(t *testing.T) {
	tests := map[string]string{
		`{"account":{"timezone":"UTC","token":"abc123"},"limits":{}}`: `{"account":{"timezone":"UTC","token":""},"limits":{}}`,
		`{"account":{"token":""},"a":null}`:                           `{"account":{"token":""},"a":null}`,
		`{"account":{"token":null},"a":null}`:                         `{"account":{"token":null},"a":null}`,
		`{"account":{}}`:                                              `{"account":{}}`,
	}
	for settings, want := range tests {
		if got, err := maskToken(json.RawMessage(settings)); err != nil || string(got) != want {
			t.Errorf("maskToken(%s) = %s, %v, want %s", settings, got, err, want)
		}
	}
	if _, err := maskToken(json.RawMessage(`{"account":{"token":123}}`)); err == nil {
		t.Error("a token that can't be masked should fail")
	}
}

func parseJSON[T any](t *testing.T, s string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestParseConfig(t *testing.T) {
	env := map[string]string{
		"TRAKT_CLIENT_ID":    "env-id",
		"TRAKT_ACCESS_TOKEN": "env-token",
		"TRAKT_DATA_EXCLUDE": "comments-*:likes-*",
	}
	cfg, err := parseConfig([]string{"export", "--output-dir", "data/"}, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.command != "export" || cfg.outputDir != "data/" || cfg.traktURL != defaultTraktURL {
		t.Errorf("got %+v", cfg)
	}
	if want := []string{"comments-*", "likes-*"}; !slices.Equal(cfg.exclude, want) {
		t.Errorf("exclude: got %v, want %v", cfg.exclude, want)
	}

	cfg, err = parseConfig([]string{"-v", "export", "-output-dir=data", "-exclude", "a", "-exclude", "b", "-trakt-client-id", "flag-id"}, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.verbose || cfg.traktClientID != "flag-id" || cfg.traktAccessToken != "env-token" || !slices.Equal(cfg.exclude, []string{"a", "b"}) {
		t.Errorf("flags should override env: got %+v", cfg)
	}

	for _, args := range [][]string{nil, {"unknown"}, {"export"}, {"export", "extra", "-output-dir", "data"}, {"export", "-output-dir", "data", "-exclude", "["}} {
		if _, err := parseConfig(args, mapEnv(env), io.Discard); err == nil {
			t.Errorf("%v: expected an error", args)
		}
	}
	if cfg, err := parseConfig([]string{"-V"}, mapEnv(nil), io.Discard); err != nil || !cfg.showVersion {
		t.Errorf("-V: got %+v, %v", cfg, err)
	}
}

func TestConfigCredentials(t *testing.T) {
	tests := []struct {
		name string
		cfg  config
		ok   bool
	}{
		{"tokens", config{command: "export", outputDir: "d", traktURL: defaultTraktURL, traktClientID: "id", traktAccessToken: "tok"}, true},
		{"proxy", config{command: "export", outputDir: "d", traktURL: "http://trakt-proxy.example"}, true},
		{"missing token", config{command: "export", outputDir: "d", traktURL: defaultTraktURL, traktClientID: "id"}, false},
		{"default url with slash", config{command: "export", outputDir: "d", traktURL: defaultTraktURL + "/"}, false},
	}
	for _, tt := range tests {
		if err := tt.cfg.validate(); (err == nil) != tt.ok {
			t.Errorf("%s: validate() = %v, want ok=%v", tt.name, err, tt.ok)
		}
	}
}

func TestParseConfigHelpHidesEnv(t *testing.T) {
	var out bytes.Buffer
	_, err := parseConfig([]string{"-h"}, mapEnv(map[string]string{"TRAKT_ACCESS_TOKEN": "secret-value"}), &out)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("got %v, want flag.ErrHelp", err)
	}
	if strings.Contains(out.String(), "secret-value") || !strings.Contains(out.String(), "env TRAKT_ACCESS_TOKEN") {
		t.Errorf("unexpected help output:\n%s", out.String())
	}
}

func testTrakt(t *testing.T) trakt {
	t.Helper()
	tr := trakt{
		baseURL:     cmp.Or(os.Getenv("TRAKT_API_URL"), defaultTraktURL),
		clientID:    os.Getenv("TRAKT_CLIENT_ID"),
		accessToken: os.Getenv("TRAKT_ACCESS_TOKEN"),
	}
	if tr.baseURL == defaultTraktURL && (tr.clientID == "" || tr.accessToken == "") {
		t.Skip("TRAKT_CLIENT_ID and TRAKT_ACCESS_TOKEN, or TRAKT_API_URL, not set")
	}
	return tr
}

func TestTraktPages(t *testing.T) {
	t.Parallel()
	items, err := testTrakt(t).pages(t.Context(), "/sync/watched/shows", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		show := parseJSON[struct {
			Show traktList `json:"show"`
		}](t, string(item))
		if show.Show.IDs.Trakt == 0 {
			t.Errorf("show without an ID: %s", item)
		}
	}
	t.Logf("%d watched shows", len(items))
}

func TestTraktSettings(t *testing.T) {
	t.Parallel()
	e := exporter{trakt: testTrakt(t), dir: t.TempDir()}
	if err := e.saveSettings(t.Context()); err != nil {
		t.Fatal(err)
	}
	var settings struct {
		Account struct {
			Token *string `json:"token"`
		} `json:"account"`
		Browsing map[string]any `json:"browsing"`
		Sharing  map[string]any `json:"sharing"`
	}
	if err := e.read(settingsName, &settings); err != nil {
		t.Fatal(err)
	}
	if settings.Account.Token == nil || *settings.Account.Token != "" {
		t.Error("the account token is missing or not masked")
	}
	if len(settings.Browsing) == 0 || len(settings.Sharing) == 0 {
		t.Error("the browsing or sharing settings are missing")
	}
}
