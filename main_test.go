package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"maps"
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
	e := newExporter(trakt{}, "data", []string{"", "comments/", "likes", "./data/lists/watchlist.json"})
	tests := map[string]bool{
		"comments/comments-movies.json": true,
		"likes/likes-lists.json":        true,
		"lists/watchlist.json":          true,
		"lists/lists.json":              false,
		"user/profile.json":             false,
	}
	for path, want := range tests {
		if got := e.excluded(path); got != want {
			t.Errorf("excluded(%q) = %v, want %v", path, got, want)
		}
	}
	if newExporter(trakt{}, "data", []string{"like"}).excluded("likes/likes-lists.json") {
		t.Error("a partial name should not match")
	}
}

func TestExportPathsUnique(t *testing.T) {
	seen := make(map[string]bool)
	for _, x := range exports {
		if seen[x.path] {
			t.Errorf("duplicate export %s", x.path)
		}
		seen[x.path] = true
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

func TestPreviousProgress(t *testing.T) {
	e := newExporter(trakt{}, t.TempDir(), nil)
	watched := func(plays1, aired2 string) string {
		return `[
			{"plays": ` + plays1 + `, "last_watched_at": "a", "reset_at": null, "show": {"ids": {"trakt": 1}, "aired_episodes": 5}},
			{"plays": 2, "last_watched_at": "b", "reset_at": null, "show": {"ids": {"trakt": 2}, "aired_episodes": ` + aired2 + `}},
			{"plays": 3, "last_watched_at": "c", "reset_at": null, "show": {"ids": {"trakt": 3}, "aired_episodes": 9}}
		]`
	}
	if got, err := e.previousProgress(nil); err != nil || got != nil {
		t.Errorf("without an export: got %v, %v", got, err)
	}
	for path, data := range map[string]string{
		watchedShows.path: watched("1", "7"),
		progressPath: `[
			{"show": {"ids": {"trakt": 1}}, "progress": {"aired": 5}},
			{"show": {"ids": {"trakt": 2}}, "progress": {"aired": 7}},
			{"show": {"ids": {"trakt": 3}}, "progress": {"aired": 9}}
		]`,
	} {
		if err := writeFile(filepath.Join(e.dir, path), []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		name    string
		watched string
		want    []int
	}{
		{"unchanged", watched("1", "7"), []int{1, 2, 3}},
		{"new play", watched("2", "7"), []int{2, 3}},
		{"new episode aired", watched("1", "8"), []int{1, 3}},
	}
	for _, tt := range tests {
		got, err := e.previousProgress(parseJSON[[]watchedShow](t, tt.watched))
		if err != nil {
			t.Fatal(err)
		}
		if ids := slices.Sorted(maps.Keys(got)); !slices.Equal(ids, tt.want) {
			t.Errorf("%s: got %v, want %v", tt.name, ids, tt.want)
		}
	}
}

func TestUpNext(t *testing.T) {
	watched := parseJSON[[]watchedShow](t, `[{"plays": 4, "show": {"ids": {"trakt": 1}}}]`)
	progress := parseJSON[[]progressShow](t, `[
		{"show": {"title": "A & B", "ids": {"trakt": 1}}, "progress": {"aired": 3, "completed": 1, "last_watched_at": "x", "reset_at": null, "stats": {"play_count": 9, "minutes_left": 5}, "seasons": [], "next_episode": {"number": 2}, "last_episode": null}},
		{"show": {"ids": {"trakt": 2}}, "progress": {"aired": 3, "completed": 3, "next_episode": {"number": 4}}},
		{"show": {"ids": {"trakt": 3}}, "progress": {"aired": 3, "completed": 1, "next_episode": null}},
		{"show": {"ids": {"trakt": 4}}, "progress": {"aired": 3, "completed": 1, "next_episode": {"number": 2}}}
	]`)
	shows, err := upNext(watched, progress, map[int]bool{4: true})
	if err != nil {
		t.Fatal(err)
	}
	data, err := marshalJSON(shows)
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	if err := json.Compact(&got, data); err != nil {
		t.Fatal(err)
	}
	want := `[{"show":{"title":"A & B","ids":{"trakt":1}},"progress":{"aired":3,"completed":1,"hidden":0,"last_watched_at":"x","reset_at":null,"stats":{"play_count":4,"minutes_left":0,"minutes_watched":0},"next_episode":{"number":2},"last_episode":null}}]`
	if got.String() != want {
		t.Errorf("got %s, want %s", got.String(), want)
	}
}

func TestMediaCachePath(t *testing.T) {
	c := mediaCache{dir: "cache"}
	for id, want := range map[int]string{
		7:       "cache/media/shows/70/7.json",
		42:      "cache/media/shows/42/42.json",
		1193890: "cache/media/shows/11/1193890.json",
	} {
		if got := filepath.ToSlash(c.path("shows", id)); got != want {
			t.Errorf("path(%d) = %s, want %s", id, got, want)
		}
	}
}

func TestMediaCacheStore(t *testing.T) {
	c := mediaCache{dir: t.TempDir()}
	body, err := withField(json.RawMessage(`{"year": 1999, "updated_at": "2026-01-02T03:04:05.000Z"}`), "releases", json.RawMessage(`[{"release_type":"tv"}]`))
	if err != nil {
		t.Fatal(err)
	}
	var stored, loaded movie
	if err := c.store("movies", 1, body, &stored); err != nil {
		t.Fatal(err)
	}
	if !c.load("movies", 1, &loaded) || loaded.Year != 1999 || len(loaded.Releases) != 1 || stored.Year != 1999 {
		t.Errorf("got %+v and %+v", stored, loaded)
	}
	info, err := os.Stat(c.path("movies", 1))
	if want := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC); err != nil || !info.ModTime().Equal(want) {
		t.Errorf("got mtime %v, %v, want %v", info.ModTime(), err, want)
	}
	if c.load("movies", 2, &loaded) {
		t.Error("loaded a missing file")
	}
}

func TestReleaseStatus(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct{ releases, want string }{
		{`[]`, "unknown"},
		{`[{"release_date":"2026-07-01","release_type":"theatrical"}]`, "unknown"},
		{`[{"release_date":"2026-05-01","release_type":"digital"},{"release_date":"2026-04-01","release_type":"theatrical"},{"release_date":"2026-08-01","release_type":"physical"}]`, "digital"},
		{`[{"release_date":"2026-05-01T00:00:00.000Z","release_type":"premiere"},{"release_date":"2026-05-01","release_type":"hologram"}]`, "premiere"},
	}
	for _, tt := range tests {
		m := parseJSON[movie](t, `{"releases":`+tt.releases+`}`)
		if got := m.releaseStatus(now); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.releases, got, tt.want)
		}
	}
}

func TestAirYear(t *testing.T) {
	s := show{Year: 2003}
	if got := airYear(s, "2007-02-17T03:00:00.000Z", ""); got != "2007" {
		t.Errorf("season year: got %s", got)
	}
	if got := airYear(s, "2007-02-17T03:00:00.000Z", "2008-01-12T03:00:00.000Z"); got != "2008" {
		t.Errorf("episode year: got %s", got)
	}
	if got := airYear(show{}); got != unknownYear {
		t.Errorf("unknown year: got %s", got)
	}
}

func TestAiredLabels(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		season      season
		firstAired  string
		seasonAired string
		aired       string
	}{
		{season{EpisodeCount: 0, AiredEpisodes: 0}, "", "not aired", "not aired"},
		{season{EpisodeCount: 8, AiredEpisodes: 3}, "2026-05-01T00:00:00.000Z", "airing", "aired"},
		{season{EpisodeCount: 8, AiredEpisodes: 3}, "2026-07-01T00:00:00.000Z", "airing", "not aired"},
		{season{EpisodeCount: 8, AiredEpisodes: 8}, "", "aired", "aired"},
	}
	for _, tt := range tests {
		seasonAired, aired := airedLabels(tt.season, episode{FirstAired: tt.firstAired}, now)
		if seasonAired != tt.seasonAired || aired != tt.aired {
			t.Errorf("%+v %q: got %s, %s", tt.season, tt.firstAired, seasonAired, aired)
		}
	}
}

func TestMetricsEncode(t *testing.T) {
	m := newMetrics(mediaCache{})
	m.vipYears.add(10, "some\"one")
	m.listCount.add(1, "on-deck", "movie", "released/digital", "2026")
	m.listCount.add(1, "on-deck", "movie", "released/digital", "2026")
	m.watchlistMinutes.add(0, "movie", "rumored", unknownYear)
	got := string(m.encode())
	for _, want := range []string{
		"# HELP trakt_vip_years Trakt VIP years\n# TYPE trakt_vip_years gauge\ntrakt_vip_years{username=\"some\\\"one\"} 10.0\n# HELP trakt_collection_count ",
		"trakt_list_count{list=\"on-deck\",media_type=\"movie\",status=\"released/digital\",year=\"2026\"} 2.0\n",
		"trakt_watchlist_minutes{media_type=\"movie\",status=\"rumored\",year=\"3000\"} 0.0\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if n := strings.Count(got, "# TYPE "); n != 11 {
		t.Errorf("got %d metrics, want 11", n)
	}
	for _, g := range []gauge{m.vipYears, m.collectionCount, m.listCount, m.ratingsCount, m.watchlistCount, m.showProgressCount} {
		if !slices.IsSorted(g.labels) {
			t.Errorf("%s: labels are not sorted: %v", g.name, g.labels)
		}
	}
}

func TestSkipMissing(t *testing.T) {
	if err := skipMissing(&statusError{status: 404}); err != nil {
		t.Errorf("404: got %v", err)
	}
	if err := skipMissing(&statusError{status: 503}); err == nil {
		t.Error("503 should not be skipped")
	}
}

func TestParseAge(t *testing.T) {
	for s, want := range map[string]time.Duration{"": 0, "0": 0, "1d": 24 * time.Hour, "30d": 720 * time.Hour} {
		if got, err := parseAge(s); err != nil || got != want {
			t.Errorf("parseAge(%q) = %v, %v", s, got, err)
		}
	}
	for _, s := range []string{"1", "d", "1h", "-1d"} {
		if _, err := parseAge(s); err == nil {
			t.Errorf("parseAge(%q) should fail", s)
		}
	}
}

func TestParseLimit(t *testing.T) {
	for s, want := range map[string]int{"1%": 5, "0.5%": 2, "100%": 500, "0": 0, "20": 20, "9999": 500} {
		if got, err := parseLimit(s, 500); err != nil || got != want {
			t.Errorf("parseLimit(%q) = %v, %v, want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"", "101%", "-1", "-1%", "x", "NaN%"} {
		if _, err := parseLimit(s, 500); err == nil {
			t.Errorf("parseLimit(%q) should fail", s)
		}
	}
}

func TestPruneCache(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	for name, age := range map[string]time.Duration{"old.json": 48 * time.Hour, "new.json": time.Hour, "future.json": -time.Hour, "old.txt": 48 * time.Hour} {
		path := filepath.Join(dir, "media", name)
		if err := writeFile(path, []byte("{}")); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	remaining := func() []string {
		var names []string
		entries, err := os.ReadDir(filepath.Join(dir, "media"))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}
	if err := pruneCache(dir, 24*time.Hour, "100%", true); err != nil || len(remaining()) != 4 {
		t.Errorf("dry run: got %v, %v", remaining(), err)
	}
	if err := pruneCache(dir, 24*time.Hour, "100%", false); err != nil {
		t.Fatal(err)
	}
	if got, want := remaining(), []string{"future.json", "new.json", "old.txt"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	missing := filepath.Join(dir, "missing")
	if err := errors.Join(pruneCache(missing, 0, "1%", false), cacheStats(missing), cacheStats(dir)); err != nil {
		t.Error(err)
	}
}

func TestParseConfig(t *testing.T) {
	env := map[string]string{
		"TRAKT_CLIENT_ID":        "env-id",
		"TRAKT_ACCESS_TOKEN":     "env-token",
		"TRAKT_DATA_EXCLUDE":     "comments/:likes/",
		"TRAKT_DATA_CACHE_LIMIT": "2%",
		"XDG_CACHE_HOME":         ".cache/",
	}
	cfg, err := parseConfig([]string{"export", "--output-dir", "data/"}, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.command != "export" || cfg.outputDir != "data/" || cfg.traktURL != defaultTraktURL || cfg.limit != "2%" || cfg.minAge != "1d" {
		t.Errorf("got %+v", cfg)
	}
	if want := []string{"comments/", "likes/"}; !slices.Equal(cfg.exclude, want) {
		t.Errorf("exclude: got %v, want %v", cfg.exclude, want)
	}
	if want := filepath.Join(".cache", "trakt-data"); cfg.cacheDir != want {
		t.Errorf("cache dir: got %s, want %s", cfg.cacheDir, want)
	}

	cfg, err = parseConfig([]string{"-v", "export", "-output-dir=data", "-exclude", "a", "-exclude", "b", "-trakt-client-id", "flag-id"}, mapEnv(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.verbose || cfg.traktClientID != "flag-id" || cfg.traktAccessToken != "env-token" || !slices.Equal(cfg.exclude, []string{"a", "b"}) {
		t.Errorf("flags should override env: got %+v", cfg)
	}

	for _, args := range [][]string{nil, {"unknown"}, {"cache-stats", "extra"}, {"export"}, {"export", "-output-dir", "data", "-n"}} {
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
		{"proxy", config{command: "metrics", outputDir: "d", traktURL: "http://trakt-proxy.example"}, true},
		{"missing token", config{command: "export", outputDir: "d", traktURL: defaultTraktURL, traktClientID: "id"}, false},
		{"default url with slash", config{command: "export", outputDir: "d", traktURL: defaultTraktURL + "/"}, false},
		{"cache command", config{command: "cache-stats", traktURL: defaultTraktURL}, true},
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
	items, err := testTrakt(t).pages(t.Context(), watchedShows.endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	shows, err := decodeItems[watchedShow](items)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range shows {
		if ref, _, err := s.parse(); err != nil || ref.IDs.Trakt == 0 {
			t.Errorf("show without an ID: %s, %v", s.Show, err)
		}
	}
	t.Logf("%d watched shows", len(shows))
}

func TestTraktMedia(t *testing.T) {
	t.Parallel()
	c := mediaCache{trakt: testTrakt(t), dir: t.TempDir(), refetched: make(map[int]bool)}
	const breakingBad = 1388
	for _, source := range []string{"network", "cache"} {
		ctx := t.Context()
		if source == "cache" {
			// Everything is cached by now, so no request is needed.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		}
		info, err := c.episodeInfo(ctx, breakingBad, 0, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.kind != "episode" || info.status != "ended" || info.year != "2008" || info.runtime == 0 {
			t.Errorf("%s: got %+v", source, info)
		}
	}
	if _, err := c.show(t.Context(), 999999999); !isNotFound(err) {
		t.Errorf("missing show: got %v, want 404", err)
	}
}
