package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// unknownYear stands in for media without a release date yet.
const unknownYear = "3000"

type mediaRef struct {
	IDs struct {
		Trakt int `json:"trakt"`
	} `json:"ids"`
}

type episodeRef struct {
	mediaRef
	Season int `json:"season"`
	Number int `json:"number"`
}

// mediaItem is an entry of a list, the history or ratings.
type mediaItem struct {
	Type    string     `json:"type"`
	Rating  int        `json:"rating"`
	Movie   mediaRef   `json:"movie"`
	Show    mediaRef   `json:"show"`
	Episode episodeRef `json:"episode"`
}

type showSeasons struct {
	Show    mediaRef `json:"show"`
	Seasons []struct {
		Number   int `json:"number"`
		Episodes []struct {
			Number    int  `json:"number"`
			Completed bool `json:"completed"`
		} `json:"episodes"`
	} `json:"seasons"`
}

type showProgress struct {
	Show     mediaRef    `json:"show"`
	Progress showSeasons `json:"progress"`
}

type namedList struct {
	slug  string
	items []mediaItem
}

// exportData is everything the metrics need from an export.
type exportData struct {
	profile struct {
		Username string `json:"username"`
		VIPYears int    `json:"vip_years"`
	}
	collectedMovies []mediaItem
	collectedShows  []showSeasons
	episodeRatings  []mediaItem
	movieRatings    []mediaItem
	showRatings     []mediaItem
	lists           []namedList
	history         []mediaItem
	watchlist       []mediaItem
	progress        []showProgress
	hiddenShows     []mediaItem
}

func loadExport(dir string) (exportData, error) {
	var d exportData
	var lists []struct {
		IDs struct {
			Trakt int    `json:"trakt"`
			Slug  string `json:"slug"`
		} `json:"ids"`
	}
	var dropped, hidden []mediaItem
	for _, f := range []struct {
		path string
		v    any
	}{
		{"user/profile.json", &d.profile},
		{"collection/collection-movies.json", &d.collectedMovies},
		{"collection/collection-shows.json", &d.collectedShows},
		{"ratings/ratings-episodes.json", &d.episodeRatings},
		{"ratings/ratings-movies.json", &d.movieRatings},
		{"ratings/ratings-shows.json", &d.showRatings},
		{"lists/lists.json", &lists},
		{"watched/history.json", &d.history},
		{"lists/watchlist.json", &d.watchlist},
		{"watched/progress-shows.json", &d.progress},
		{"hidden/hidden-dropped.json", &dropped},
		{"hidden/hidden-progress-watched.json", &hidden},
	} {
		if err := readJSON(filepath.Join(dir, f.path), f.v); err != nil {
			return d, err
		}
	}
	d.hiddenShows = append(dropped, hidden...)
	for _, l := range lists {
		list := namedList{slug: l.IDs.Slug}
		path := fmt.Sprintf("lists/list-%d-%s.json", l.IDs.Trakt, l.IDs.Slug)
		if err := readJSON(filepath.Join(dir, path), &list.items); err != nil {
			return d, err
		}
		d.lists = append(d.lists, list)
	}
	return d, nil
}

type movie struct {
	Year      int    `json:"year"`
	Runtime   int    `json:"runtime"`
	Status    string `json:"status"`
	UpdatedAt string `json:"updated_at"`
	Releases  []struct {
		Date string `json:"release_date"`
		Type string `json:"release_type"`
	} `json:"releases"`
}

type show struct {
	Title string `json:"title"`
	Year  int    `json:"year"`
	IDs   struct {
		Trakt int    `json:"trakt"`
		Slug  string `json:"slug"`
	} `json:"ids"`
	Runtime       int    `json:"runtime"`
	Status        string `json:"status"`
	AiredEpisodes int    `json:"aired_episodes"`
	Seasons       []struct {
		mediaRef
		Number int `json:"number"`
	} `json:"seasons"`
}

type season struct {
	Number        int          `json:"number"`
	EpisodeCount  int          `json:"episode_count"`
	AiredEpisodes int          `json:"aired_episodes"`
	FirstAired    string       `json:"first_aired"`
	Episodes      []episodeRef `json:"episodes"`
}

type episode struct {
	mediaRef
	Number     int    `json:"number"`
	FirstAired string `json:"first_aired"`
	Runtime    int    `json:"runtime"`
}

// mediaCache keeps details of movies and shows between runs. A file is only
// fetched again after prune-cache deletes it.
type mediaCache struct {
	trakt     trakt
	dir       string
	refetched map[int]bool
}

func (c mediaCache) path(kind string, id int) string {
	name := strconv.Itoa(id)
	prefix := (name + "0")[:2]
	return filepath.Join(c.dir, "media", kind, prefix, name+".json")
}

func (c mediaCache) load(kind string, id int, v any) bool {
	err := readJSON(c.path(kind, id), v)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Warn("ignoring unreadable cache file", "err", err)
	}
	return err == nil
}

// store saves a file dated by the item's updated_at, which prune-cache uses
// to leave recently changed items alone.
func (c mediaCache) store(kind string, id int, body json.RawMessage, v any) error {
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("parse Trakt %s %d: %w", kind, id, err)
	}
	data, err := marshalJSON(body)
	if err != nil {
		return err
	}
	path := c.path(kind, id)
	if err := writeFile(path, data); err != nil {
		return err
	}
	var item struct {
		UpdatedAt time.Time `json:"updated_at"`
	}
	if err := json.Unmarshal(body, &item); err != nil {
		return fmt.Errorf("parse Trakt %s %d: %w", kind, id, err)
	}
	if item.UpdatedAt.IsZero() {
		return nil
	}
	return os.Chtimes(path, item.UpdatedAt, item.UpdatedAt)
}

// withField appends a field to a JSON object.
func withField(object json.RawMessage, name string, value json.RawMessage) (json.RawMessage, error) {
	head, ok := bytes.CutSuffix(bytes.TrimSpace(object), []byte("}"))
	head = bytes.TrimSpace(head)
	if !ok || len(head) < 2 {
		return nil, fmt.Errorf("cannot add %q to JSON %.20q", name, object)
	}
	return slices.Concat(head, []byte(`,"`+name+`":`), value, []byte("}")), nil
}

// getWith fetches an item with full details and adds a field from a second endpoint.
func (c mediaCache) getWith(ctx context.Context, path, field, fieldPath string) (json.RawMessage, error) {
	body, err := c.trakt.get(ctx, path, url.Values{"extended": {"full"}})
	if err != nil {
		return nil, err
	}
	value, err := c.trakt.get(ctx, fieldPath, nil)
	if err != nil {
		return nil, err
	}
	return withField(body, field, value)
}

func (c mediaCache) movie(ctx context.Context, id int) (movie, error) {
	var m movie
	if c.load("movies", id, &m) {
		return m, nil
	}
	path := fmt.Sprintf("/movies/%d", id)
	body, err := c.getWith(ctx, path, "releases", path+"/releases/us")
	if err != nil {
		return movie{}, err
	}
	m = movie{}
	return m, c.store("movies", id, body, &m)
}

func (c mediaCache) show(ctx context.Context, id int) (show, error) {
	var s show
	if c.load("shows", id, &s) {
		return s, nil
	}
	return c.fetchShow(ctx, id)
}

func (c mediaCache) fetchShow(ctx context.Context, id int) (show, error) {
	path := fmt.Sprintf("/shows/%d", id)
	body, err := c.getWith(ctx, path, "seasons", path+"/seasons")
	if err != nil {
		return show{}, err
	}
	var s show
	err = c.store("shows", id, body, &s)
	return s, err
}

func (c mediaCache) season(ctx context.Context, showID, id, number int) (season, error) {
	var s season
	if c.load("seasons", id, &s) {
		return s, nil
	}
	path := fmt.Sprintf("/shows/%d/seasons/%d", showID, number)
	body, err := c.trakt.get(ctx, path+"/info", url.Values{"extended": {"full"}})
	if err != nil {
		return season{}, err
	}
	episodes, err := c.trakt.get(ctx, path, nil)
	if err != nil {
		return season{}, err
	}
	var parent *struct {
		Title json.RawMessage `json:"title"`
		Year  json.RawMessage `json:"year"`
		IDs   json.RawMessage `json:"ids"`
	}
	c.load("shows", showID, &parent)
	parentJSON, err := marshalJSON(parent)
	if err != nil {
		return season{}, err
	}
	if body, err = withField(body, "show", parentJSON); err != nil {
		return season{}, err
	}
	if body, err = withField(body, "episodes", episodes); err != nil {
		return season{}, err
	}
	s = season{}
	err = c.store("seasons", id, body, &s)
	return s, err
}

// episodeID looks up an episode by number, or returns 0 when the show's
// details don't list it.
func (c mediaCache) episodeID(ctx context.Context, showID, seasonNumber, number int) (int, error) {
	seasonID := func(s show) int {
		for _, season := range s.Seasons {
			if season.Number == seasonNumber {
				return season.IDs.Trakt
			}
		}
		return 0
	}
	s, err := c.show(ctx, showID)
	if err != nil {
		return 0, err
	}
	id := seasonID(s)
	if id == 0 && !c.refetched[showID] {
		// The season may be newer than the cached show.
		c.refetched[showID] = true
		if s, err = c.fetchShow(ctx, showID); err != nil {
			return 0, err
		}
		id = seasonID(s)
	}
	if id == 0 {
		slog.Warn("season not found", "show", s.Title, "season", seasonNumber)
		return 0, nil
	}
	season, err := c.season(ctx, showID, id, seasonNumber)
	if err != nil {
		return 0, err
	}
	for _, e := range season.Episodes {
		if e.Number == number {
			return e.IDs.Trakt, nil
		}
	}
	slog.Warn("episode not found", "show", s.Title, "season", seasonNumber, "episode", number)
	return 0, nil
}

// episode returns an episode's details. An id of 0 is looked up.
func (c mediaCache) episode(ctx context.Context, showID, id, seasonNumber, number int) (episode, error) {
	var e episode
	if id == 0 {
		var err error
		if id, err = c.episodeID(ctx, showID, seasonNumber, number); err != nil {
			return e, err
		}
	}
	if id != 0 && c.load("episodes", id, &e) {
		return e, nil
	}
	path := fmt.Sprintf("/shows/%d/seasons/%d/episodes/%d", showID, seasonNumber, number)
	body, err := c.trakt.get(ctx, path, url.Values{"extended": {"full"}})
	if err != nil {
		return episode{}, err
	}
	if id == 0 {
		var ref mediaRef
		if err := json.Unmarshal(body, &ref); err != nil {
			return episode{}, fmt.Errorf("parse Trakt %s: %w", path, err)
		}
		id = ref.IDs.Trakt
	}
	e = episode{}
	err = c.store("episodes", id, body, &e)
	return e, err
}

// releaseTypes are in the order that a movie usually becomes available.
var releaseTypes = []string{"unknown", "premiere", "limited", "theatrical", "digital", "physical", "tv"}

// releaseStatus returns the latest type of release that has happened.
func (m movie) releaseStatus(now time.Time) string {
	latest := 0
	for _, r := range m.Releases {
		date, err := parseDate(r.Date)
		if err != nil {
			slog.Warn("invalid release date", "date", r.Date)
			continue
		}
		if date.After(now) {
			continue
		}
		i := slices.Index(releaseTypes, r.Type)
		if i < 0 {
			slog.Warn("unknown release type", "type", r.Type)
			continue
		}
		latest = max(latest, i)
	}
	return releaseTypes[latest]
}

func parseDate(s string) (time.Time, error) {
	if t, err := time.Parse(time.DateOnly, s); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC3339, s)
}

type mediaInfo struct {
	kind    string
	status  string
	year    string
	runtime int
}

func yearLabel(year int) string {
	if year == 0 {
		return unknownYear
	}
	return strconv.Itoa(year)
}

// airYear is the year of the most specific date known.
func airYear(s show, dates ...string) string {
	year := yearLabel(s.Year)
	for _, date := range dates {
		if t, err := parseDate(date); err == nil {
			year = strconv.Itoa(t.Year())
		}
	}
	return year
}

func statusLabel(status string) string {
	if status == "" {
		return "unknown"
	}
	return status
}

func (c mediaCache) movieInfo(ctx context.Context, id int) (mediaInfo, error) {
	m, err := c.movie(ctx, id)
	if err != nil {
		return mediaInfo{}, err
	}
	status := statusLabel(m.Status)
	release := m.releaseStatus(time.Now())
	if status == "released" {
		status += "/" + release
	} else if release != "unknown" {
		slog.Debug("unreleased movie has a release", "trakt_id", id, "status", status, "release", release)
	}
	return mediaInfo{kind: "movie", status: status, year: yearLabel(m.Year), runtime: m.Runtime}, nil
}

func (c mediaCache) showInfo(ctx context.Context, id int) (mediaInfo, error) {
	s, err := c.show(ctx, id)
	if err != nil {
		return mediaInfo{}, err
	}
	return mediaInfo{kind: "show", status: statusLabel(s.Status), year: yearLabel(s.Year), runtime: s.Runtime * s.AiredEpisodes}, nil
}

func (c mediaCache) episodeInfo(ctx context.Context, showID, id, seasonNumber, number int) (mediaInfo, error) {
	s, err := c.show(ctx, showID)
	if err != nil {
		return mediaInfo{}, err
	}
	e, err := c.episode(ctx, showID, id, seasonNumber, number)
	if err != nil {
		return mediaInfo{}, err
	}
	return mediaInfo{kind: "episode", status: statusLabel(s.Status), year: airYear(s, e.FirstAired), runtime: e.Runtime}, nil
}

func (c mediaCache) info(ctx context.Context, kind string, item mediaItem) (mediaInfo, error) {
	switch kind {
	case "movie":
		return c.movieInfo(ctx, item.Movie.IDs.Trakt)
	case "show":
		return c.showInfo(ctx, item.Show.IDs.Trakt)
	default:
		e := item.Episode
		return c.episodeInfo(ctx, item.Show.IDs.Trakt, e.IDs.Trakt, e.Season, e.Number)
	}
}

type sample struct {
	labels string
	value  int
}

type gauge struct {
	name    string
	help    string
	labels  []string // in alphabetical order
	samples []*sample
	index   map[string]*sample
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

// add increases the sample with the given label values, in the order of g.labels.
func (g *gauge) add(n int, values ...string) {
	pairs := make([]string, len(g.labels))
	for i, name := range g.labels {
		pairs[i] = name + `="` + labelEscaper.Replace(values[i]) + `"`
	}
	labels := strings.Join(pairs, ",")
	s, ok := g.index[labels]
	if !ok {
		s = &sample{labels: labels}
		if g.index == nil {
			g.index = make(map[string]*sample)
		}
		g.index[labels] = s
		g.samples = append(g.samples, s)
	}
	s.value += n
}

func (g *gauge) write(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "# HELP %s %s\n# TYPE %s gauge\n", g.name, g.help, g.name)
	for _, s := range g.samples {
		fmt.Fprintf(buf, "%s{%s} %d.0\n", g.name, s.labels, s.value)
	}
}

type metrics struct {
	media mediaCache

	vipYears            gauge
	collectionCount     gauge
	listCount           gauge
	listMinutes         gauge
	ratingsCount        gauge
	watchedCount        gauge
	watchedMinutes      gauge
	watchlistCount      gauge
	watchlistMinutes    gauge
	showProgressCount   gauge
	showProgressMinutes gauge
}

func newMetrics(media mediaCache) *metrics {
	item := []string{"media_type", "year"}
	status := []string{"media_type", "status", "year"}
	list := []string{"list", "media_type", "status", "year"}
	progress := []string{"completed", "episode_aired", "hidden", "season_aired", "show", "year"}
	return &metrics{
		media:               media,
		vipYears:            gauge{name: "trakt_vip_years", help: "Trakt VIP years", labels: []string{"username"}},
		collectionCount:     gauge{name: "trakt_collection_count", help: "Number of items in Trakt collection", labels: item},
		listCount:           gauge{name: "trakt_list_count", help: "Number of items in Trakt lists", labels: list},
		listMinutes:         gauge{name: "trakt_list_minutes", help: "Number of minutes in Trakt lists", labels: list},
		ratingsCount:        gauge{name: "trakt_ratings_count", help: "Number of items in Trakt ratings", labels: []string{"media_type", "rating", "year"}},
		watchedCount:        gauge{name: "trakt_watched_count", help: "Number of items in Trakt watched", labels: item},
		watchedMinutes:      gauge{name: "trakt_watched_minutes", help: "Number of minutes in Trakt watched", labels: item},
		watchlistCount:      gauge{name: "trakt_watchlist_count", help: "Number of items in Trakt watchlist", labels: status},
		watchlistMinutes:    gauge{name: "trakt_watchlist_minutes", help: "Number of minutes in Trakt watchlist", labels: status},
		showProgressCount:   gauge{name: "trakt_show_progress_count", help: "Number of episodes of watched shows", labels: progress},
		showProgressMinutes: gauge{name: "trakt_show_progress_minutes", help: "Number of minutes of watched shows", labels: progress},
	}
}

func (m *metrics) encode() []byte {
	var buf bytes.Buffer
	for _, g := range []*gauge{
		&m.vipYears, &m.collectionCount, &m.listCount, &m.listMinutes, &m.ratingsCount, &m.watchedCount,
		&m.watchedMinutes, &m.watchlistCount, &m.watchlistMinutes, &m.showProgressCount, &m.showProgressMinutes,
	} {
		g.write(&buf)
	}
	return buf.Bytes()
}

// skipMissing drops the error of media that Trakt has deleted. Any other error
// would make the metrics wrong, so it is returned.
func skipMissing(err error) error {
	if isNotFound(err) {
		slog.Warn("skipping missing media", "err", err)
		return nil
	}
	return err
}

// each calls fn with the details of every item of one of the given kinds.
func (m *metrics) each(ctx context.Context, items []mediaItem, kinds []string, fn func(mediaItem, mediaInfo)) error {
	for _, item := range items {
		if !slices.Contains(kinds, item.Type) {
			slog.Warn("unknown media type", "type", item.Type)
			continue
		}
		info, err := m.media.info(ctx, item.Type, item)
		if err != nil {
			if err := skipMissing(err); err != nil {
				return err
			}
			continue
		}
		fn(item, info)
	}
	return nil
}

func (m *metrics) addCollection(ctx context.Context, d exportData) error {
	for _, item := range d.collectedMovies {
		info, err := m.media.movieInfo(ctx, item.Movie.IDs.Trakt)
		if err != nil {
			if err := skipMissing(err); err != nil {
				return err
			}
			continue
		}
		m.collectionCount.add(1, info.kind, info.year)
	}
	for _, item := range d.collectedShows {
		showID := item.Show.IDs.Trakt
		info, err := m.media.showInfo(ctx, showID)
		if err != nil {
			if err := skipMissing(err); err != nil {
				return err
			}
			continue
		}
		m.collectionCount.add(1, info.kind, info.year)
		for _, season := range item.Seasons {
			for _, e := range season.Episodes {
				info, err := m.media.episodeInfo(ctx, showID, 0, season.Number, e.Number)
				if err != nil {
					if err := skipMissing(err); err != nil {
						return err
					}
					continue
				}
				m.collectionCount.add(1, info.kind, info.year)
			}
		}
	}
	return nil
}

func (m *metrics) addItems(ctx context.Context, d exportData) error {
	for _, ratings := range [][]mediaItem{d.episodeRatings, d.movieRatings, d.showRatings} {
		err := m.each(ctx, ratings, []string{"movie", "show", "episode"}, func(item mediaItem, info mediaInfo) {
			m.ratingsCount.add(1, info.kind, strconv.Itoa(item.Rating), info.year)
		})
		if err != nil {
			return err
		}
	}
	for _, list := range d.lists {
		err := m.each(ctx, list.items, []string{"movie", "show"}, func(_ mediaItem, info mediaInfo) {
			m.listCount.add(1, list.slug, info.kind, info.status, info.year)
			m.listMinutes.add(info.runtime, list.slug, info.kind, info.status, info.year)
		})
		if err != nil {
			return err
		}
	}
	err := m.each(ctx, d.history, []string{"movie", "episode"}, func(_ mediaItem, info mediaInfo) {
		m.watchedCount.add(1, info.kind, info.year)
		m.watchedMinutes.add(info.runtime, info.kind, info.year)
	})
	if err != nil {
		return err
	}
	return m.each(ctx, d.watchlist, []string{"movie", "show", "episode"}, func(_ mediaItem, info mediaInfo) {
		m.watchlistCount.add(1, info.kind, info.status, info.year)
		m.watchlistMinutes.add(info.runtime, info.kind, info.status, info.year)
	})
}

type episodeKey struct {
	show, season, number int
}

func (m *metrics) addShowProgress(ctx context.Context, d exportData) error {
	hidden := make(map[int]bool)
	for _, item := range d.hiddenShows {
		hidden[item.Show.IDs.Trakt] = true
	}
	shows := make(map[int]bool)
	completed := make(map[episodeKey]bool)
	for _, p := range d.progress {
		id := p.Show.IDs.Trakt
		shows[id] = true
		for _, season := range p.Progress.Seasons {
			for _, e := range season.Episodes {
				if e.Completed {
					completed[episodeKey{id, season.Number, e.Number}] = true
				}
			}
		}
	}
	for _, item := range d.watchlist {
		if item.Type == "show" {
			shows[item.Show.IDs.Trakt] = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(shows)) {
		if err := m.addShow(ctx, id, hidden[id], completed); err != nil {
			return err
		}
	}
	return nil
}

func (m *metrics) addShow(ctx context.Context, id int, hidden bool, completed map[episodeKey]bool) error {
	s, err := m.media.show(ctx, id)
	if err != nil {
		return skipMissing(err)
	}
	for _, ref := range s.Seasons {
		if ref.Number == 0 {
			continue // specials
		}
		season, err := m.media.season(ctx, id, ref.IDs.Trakt, ref.Number)
		if err != nil {
			if err := skipMissing(err); err != nil {
				return err
			}
			continue
		}
		for _, e := range season.Episodes {
			episode, err := m.media.episode(ctx, id, e.IDs.Trakt, ref.Number, e.Number)
			if err != nil {
				if err := skipMissing(err); err != nil {
					return err
				}
				continue
			}
			seasonAired, episodeAired := airedLabels(season, episode, time.Now())
			labels := []string{
				strconv.FormatBool(completed[episodeKey{id, season.Number, episode.Number}]),
				episodeAired,
				strconv.FormatBool(hidden),
				seasonAired,
				s.IDs.Slug,
				airYear(s, season.FirstAired, episode.FirstAired),
			}
			m.showProgressCount.add(1, labels...)
			m.showProgressMinutes.add(episode.Runtime, labels...)
		}
	}
	return nil
}

func airedLabels(s season, e episode, now time.Time) (seasonAired, episodeAired string) {
	switch s.AiredEpisodes {
	case 0:
		seasonAired = "not aired"
	case s.EpisodeCount:
		seasonAired = "aired"
	default:
		seasonAired = "airing"
	}
	episodeAired = "not aired"
	if e.FirstAired == "" {
		if seasonAired == "aired" {
			episodeAired = "aired"
		}
	} else if t, err := parseDate(e.FirstAired); err == nil && t.Before(now) {
		episodeAired = "aired"
	}
	return seasonAired, episodeAired
}

func writeMetrics(ctx context.Context, t trakt, dataDir, cacheDir string) error {
	d, err := loadExport(dataDir)
	if err != nil {
		return err
	}
	m := newMetrics(mediaCache{trakt: t, dir: cacheDir, refetched: make(map[int]bool)})
	m.vipYears.add(d.profile.VIPYears, d.profile.Username)
	if err := m.addCollection(ctx, d); err != nil {
		return err
	}
	if err := m.addItems(ctx, d); err != nil {
		return err
	}
	if err := m.addShowProgress(ctx, d); err != nil {
		return err
	}
	return writeChanged(filepath.Join(dataDir, "metrics.prom"), m.encode())
}
