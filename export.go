package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// export is a file that holds a Trakt list as is.
type export struct {
	path     string
	endpoint string
	query    url.Values
}

var (
	watchedShows          = export{path: "watched/watched-shows.json", endpoint: "/sync/watched/shows"}
	hiddenDropped         = export{path: "hidden/hidden-dropped.json", endpoint: "/users/hidden/dropped"}
	hiddenProgressWatched = export{path: "hidden/hidden-progress-watched.json", endpoint: "/users/hidden/progress_watched"}
	history               = export{path: "watched/history.json", endpoint: "/sync/history"}
	lists                 = export{path: "lists/lists.json", endpoint: "/users/me/lists"}
)

// exports are fetched on every run. The output is public, so nothing personal
// such as friends or account settings belongs here.
var exports = []export{
	{path: "collection/collection-movies.json", endpoint: "/sync/collection/movies"},
	{path: "collection/collection-shows.json", endpoint: "/sync/collection/shows"},
	{path: "collection/collection-episodes.json", endpoint: "/sync/collection/episodes"},
	{path: "comments/comments-episodes.json", endpoint: "/users/me/comments/episodes"},
	{path: "comments/comments-lists.json", endpoint: "/users/me/comments/lists"},
	{path: "comments/comments-movies.json", endpoint: "/users/me/comments/movies"},
	{path: "comments/comments-seasons.json", endpoint: "/users/me/comments/seasons"},
	{path: "comments/comments-shows.json", endpoint: "/users/me/comments/shows"},
	{path: "hidden/hidden-calendar.json", endpoint: "/users/hidden/calendar"},
	hiddenDropped,
	{path: "hidden/hidden-progress-collected.json", endpoint: "/users/hidden/progress_collected"},
	{path: "hidden/hidden-progress-watched-reset.json", endpoint: "/users/hidden/progress_watched_reset"},
	hiddenProgressWatched,
	{path: "hidden/hidden-recommendations.json", endpoint: "/users/hidden/recommendations"},
	{path: "likes/likes-comments.json", endpoint: "/users/me/likes/comments"},
	{path: "likes/likes-lists.json", endpoint: "/users/me/likes/lists"},
	{path: "lists/collaborations.json", endpoint: "/users/me/lists/collaborations"},
	{path: "lists/favorites.json", endpoint: "/sync/favorites"},
	{path: "lists/watchlist.json", endpoint: "/sync/watchlist", query: url.Values{"sort_by": {"rank"}, "sort_how": {"asc"}}},
	{path: "notes/notes-activities.json", endpoint: "/users/me/notes/activities"},
	{path: "notes/notes-collection_items.json", endpoint: "/users/me/notes/collection_items"},
	{path: "notes/notes-episodes.json", endpoint: "/users/me/notes/episodes"},
	{path: "notes/notes-movies.json", endpoint: "/users/me/notes/movies"},
	{path: "notes/notes-people.json", endpoint: "/users/me/notes/people"},
	{path: "notes/notes-ratings.json", endpoint: "/users/me/notes/ratings"},
	{path: "notes/notes-seasons.json", endpoint: "/users/me/notes/seasons"},
	{path: "notes/notes-shows.json", endpoint: "/users/me/notes/shows"},
	{path: "ratings/ratings-episodes.json", endpoint: "/sync/ratings/episodes"},
	{path: "ratings/ratings-movies.json", endpoint: "/sync/ratings/movies"},
	{path: "ratings/ratings-seasons.json", endpoint: "/sync/ratings/seasons"},
	{path: "ratings/ratings-shows.json", endpoint: "/sync/ratings/shows"},
	{path: "watched/playback.json", endpoint: "/sync/playback"},
	{path: "watched/watched-movies.json", endpoint: "/sync/watched/movies"},
}

const (
	activitiesPath = "user/last-activities.json"
	profilePath    = "user/profile.json"
	statsPath      = "user/stats.json"
	progressPath   = "watched/progress-shows.json"
	upNextPath     = "watched/up-next.json"
)

type exporter struct {
	trakt   trakt
	dir     string
	exclude []string
	fetched map[string][]json.RawMessage
}

func newExporter(t trakt, dir string, exclude []string) *exporter {
	e := &exporter{trakt: t, dir: dir, fetched: make(map[string][]json.RawMessage)}
	for _, path := range exclude {
		switch {
		case path == "":
		case strings.HasPrefix(path, ".") || strings.HasPrefix(path, "/"):
			e.exclude = append(e.exclude, filepath.Clean(path))
		default:
			e.exclude = append(e.exclude, filepath.Join(dir, path))
		}
	}
	return e
}

func (e *exporter) excluded(path string) bool {
	path = filepath.Join(e.dir, path)
	for _, x := range e.exclude {
		if rel, err := filepath.Rel(x, path); err == nil && filepath.IsLocal(rel) {
			return true
		}
	}
	return false
}

// items fetches an export once per run.
func (e *exporter) items(ctx context.Context, x export) ([]json.RawMessage, error) {
	if items, ok := e.fetched[x.path]; ok {
		return items, nil
	}
	items, err := e.trakt.pages(ctx, x.endpoint, x.query)
	if err != nil {
		return nil, err
	}
	e.fetched[x.path] = items
	return items, nil
}

func (e *exporter) write(path string, v any) error {
	data, err := marshalJSON(v)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return writeChanged(filepath.Join(e.dir, path), data)
}

func (e *exporter) save(ctx context.Context, x export) error {
	if e.excluded(x.path) {
		return nil
	}
	items, err := e.items(ctx, x)
	if err != nil {
		return err
	}
	return e.write(x.path, items)
}

func (e *exporter) run(ctx context.Context) error {
	body, err := e.trakt.get(ctx, "/sync/last_activities", nil)
	if err != nil {
		return err
	}
	var activities lastActivities
	if err := json.Unmarshal(body, &activities); err != nil {
		return fmt.Errorf("parse Trakt last activities: %w", err)
	}
	var previous lastActivities
	if err := readJSON(filepath.Join(e.dir, activitiesPath), &previous); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	for _, x := range exports {
		if err := e.save(ctx, x); err != nil {
			return err
		}
	}
	if err := e.saveLists(ctx); err != nil {
		return err
	}
	if err := e.saveProfile(ctx); err != nil {
		return err
	}
	if err := e.saveHistory(ctx, previous, activities); err != nil {
		return err
	}
	if err := e.saveShowProgress(ctx, previous.Seasons.HiddenAt == activities.Seasons.HiddenAt); err != nil {
		return err
	}
	// Written last, so a failed run is retried in full.
	return e.write(activitiesPath, body)
}

// lastActivities holds when the account last changed, in the fields that
// decide what to fetch again.
type lastActivities struct {
	Movies struct {
		WatchedAt string `json:"watched_at"`
	} `json:"movies"`
	Episodes struct {
		WatchedAt string `json:"watched_at"`
	} `json:"episodes"`
	Seasons struct {
		HiddenAt string `json:"hidden_at"`
	} `json:"seasons"`
}

type stats struct {
	Movies struct {
		Plays int `json:"plays"`
	} `json:"movies"`
	Episodes struct {
		Plays int `json:"plays"`
	} `json:"episodes"`
}

// saveHistory writes the stats and the history. The history is too large to
// fetch on every run, so it is only fetched after plays were added or removed.
// Trakt doesn't always update watched_at when a play is removed, so the number
// of plays is compared too.
func (e *exporter) saveHistory(ctx context.Context, previous, current lastActivities) error {
	body, err := e.trakt.get(ctx, "/users/me/stats", nil)
	if err != nil {
		return err
	}
	var currentStats stats
	if err := json.Unmarshal(body, &currentStats); err != nil {
		return fmt.Errorf("parse Trakt stats: %w", err)
	}
	previousStats := currentStats
	if err := readJSON(filepath.Join(e.dir, statsPath), &previousStats); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	_, err = os.Stat(filepath.Join(e.dir, history.path))
	if err != nil || previous.Movies != current.Movies || previous.Episodes != current.Episodes || previousStats != currentStats {
		if err := e.save(ctx, history); err != nil {
			return err
		}
	}
	if e.excluded(statsPath) {
		return nil
	}
	// Written after the history, so a failed run is retried.
	return e.write(statsPath, body)
}

func (e *exporter) saveProfile(ctx context.Context) error {
	if e.excluded(profilePath) {
		return nil
	}
	body, err := e.trakt.get(ctx, "/users/me", url.Values{"extended": {"vip"}})
	if err != nil {
		return err
	}
	// Only these fields, because the output is public.
	var profile struct {
		Username json.RawMessage `json:"username"`
		Name     json.RawMessage `json:"name"`
		VIP      json.RawMessage `json:"vip"`
		VIPEP    json.RawMessage `json:"vip_ep"`
		IDs      struct {
			Slug json.RawMessage `json:"slug"`
		} `json:"ids"`
		VIPOG    json.RawMessage `json:"vip_og"`
		VIPYears json.RawMessage `json:"vip_years"`
	}
	if err := json.Unmarshal(body, &profile); err != nil {
		return fmt.Errorf("parse Trakt profile: %w", err)
	}
	return e.write(profilePath, profile)
}

type traktList struct {
	IDs struct {
		Trakt int    `json:"trakt"`
		Slug  string `json:"slug"`
	} `json:"ids"`
}

func (l traktList) path() string {
	return fmt.Sprintf("lists/list-%d-%s.json", l.IDs.Trakt, l.IDs.Slug)
}

func (e *exporter) saveLists(ctx context.Context) error {
	if e.excluded(lists.path) {
		return nil
	}
	items, err := e.items(ctx, lists)
	if err != nil {
		return err
	}
	all, err := decodeItems[traktList](items)
	if err != nil {
		return fmt.Errorf("parse Trakt lists: %w", err)
	}
	current := make(map[string]bool)
	for _, l := range all {
		x := export{path: l.path(), endpoint: fmt.Sprintf("/users/me/lists/%d/items", l.IDs.Trakt)}
		if err := e.save(ctx, x); err != nil {
			return err
		}
		current[filepath.Base(x.path)] = true
	}
	if err := e.write(lists.path, items); err != nil {
		return err
	}

	files, err := filepath.Glob(filepath.Join(e.dir, "lists", "list-*.json"))
	if err != nil {
		return err
	}
	for _, file := range files {
		name := filepath.Base(file)
		if current[name] || e.excluded(filepath.Join("lists", name)) {
			continue
		}
		slog.Info("deleting old list", "path", file)
		if err := os.Remove(file); err != nil {
			return err
		}
	}
	return nil
}

type watchedShow struct {
	Plays         int             `json:"plays"`
	LastWatchedAt string          `json:"last_watched_at"`
	LastUpdatedAt string          `json:"last_updated_at"`
	ResetAt       string          `json:"reset_at"`
	Show          json.RawMessage `json:"show"`
}

type showRef struct {
	Title         string `json:"title"`
	AiredEpisodes int    `json:"aired_episodes"`
	IDs           struct {
		Trakt int `json:"trakt"`
	} `json:"ids"`
}

// watchedState is what a show's progress depends on.
type watchedState struct {
	plays         int
	lastWatchedAt string
	lastUpdatedAt string
	resetAt       string
	airedEpisodes int
}

func (w watchedShow) parse() (showRef, watchedState, error) {
	var ref showRef
	if err := json.Unmarshal(w.Show, &ref); err != nil {
		return ref, watchedState{}, fmt.Errorf("parse watched show: %w", err)
	}
	return ref, watchedState{w.Plays, w.LastWatchedAt, w.LastUpdatedAt, w.ResetAt, ref.AiredEpisodes}, nil
}

type progressShow struct {
	Show     json.RawMessage `json:"show"`
	Progress json.RawMessage `json:"progress"`
}

// previousProgress returns the progress in the last export of each show that
// still has the same watched state.
func (e *exporter) previousProgress(watched []watchedShow) (map[int]json.RawMessage, error) {
	var oldWatched []watchedShow
	var oldProgress []progressShow
	for path, v := range map[string]any{watchedShows.path: &oldWatched, progressPath: &oldProgress} {
		if err := readJSON(filepath.Join(e.dir, path), v); errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
	}
	states := make(map[int]watchedState)
	for _, w := range oldWatched {
		ref, state, err := w.parse()
		if err != nil {
			return nil, err
		}
		states[ref.IDs.Trakt] = state
	}
	unchanged := make(map[int]bool)
	for _, w := range watched {
		ref, state, err := w.parse()
		if err != nil {
			return nil, err
		}
		old, ok := states[ref.IDs.Trakt]
		unchanged[ref.IDs.Trakt] = ok && old == state
	}
	progress := make(map[int]json.RawMessage)
	for _, p := range oldProgress {
		var ref showRef
		if err := json.Unmarshal(p.Show, &ref); err != nil {
			return nil, fmt.Errorf("parse %s: %w", progressPath, err)
		}
		if unchanged[ref.IDs.Trakt] {
			progress[ref.IDs.Trakt] = p.Progress
		}
	}
	return progress, nil
}

// saveShowProgress writes the files derived from watched shows. Trakt has no
// bulk progress endpoint, so the last export is reused where possible.
func (e *exporter) saveShowProgress(ctx context.Context, reuse bool) error {
	if e.excluded(watchedShows.path) && e.excluded(progressPath) && e.excluded(upNextPath) {
		return nil
	}
	items, err := e.items(ctx, watchedShows)
	if err != nil {
		return err
	}
	if !e.excluded(progressPath) || !e.excluded(upNextPath) {
		watched, err := decodeItems[watchedShow](items)
		if err != nil {
			return fmt.Errorf("parse Trakt watched shows: %w", err)
		}
		progress, err := e.showProgress(ctx, watched, reuse)
		if err != nil {
			return err
		}
		if !e.excluded(progressPath) {
			if err := e.write(progressPath, progress); err != nil {
				return err
			}
		}
		if !e.excluded(upNextPath) {
			if err := e.saveUpNext(ctx, watched, progress); err != nil {
				return err
			}
		}
	}
	if e.excluded(watchedShows.path) {
		return nil
	}
	// Written after the progress it is compared against on the next run.
	return e.write(watchedShows.path, items)
}

func (e *exporter) showProgress(ctx context.Context, watched []watchedShow, reuse bool) ([]progressShow, error) {
	var previous map[int]json.RawMessage
	if reuse {
		var err error
		if previous, err = e.previousProgress(watched); err != nil {
			return nil, err
		}
	}
	progress := []progressShow{}
	fetched := 0
	for _, w := range watched {
		ref, _, err := w.parse()
		if err != nil {
			return nil, err
		}
		body, ok := previous[ref.IDs.Trakt]
		if !ok {
			body, err = e.trakt.get(ctx, fmt.Sprintf("/shows/%d/progress/watched", ref.IDs.Trakt), nil)
			if isNotFound(err) {
				slog.Warn("show progress not found", "show", ref.Title, "trakt_id", ref.IDs.Trakt)
				continue
			} else if err != nil {
				return nil, err
			}
			fetched++
		}
		progress = append(progress, progressShow{Show: w.Show, Progress: body})
	}
	slog.Info("collected show progress", "shows", len(progress), "fetched", fetched)
	return progress, nil
}

type upNextShow struct {
	Show     json.RawMessage `json:"show"`
	Progress upNextProgress  `json:"progress"`
}

type upNextProgress struct {
	Aired         int             `json:"aired"`
	Completed     int             `json:"completed"`
	Hidden        int             `json:"hidden"`
	LastWatchedAt json.RawMessage `json:"last_watched_at"`
	ResetAt       json.RawMessage `json:"reset_at"`
	Stats         upNextStats     `json:"stats"`
	NextEpisode   json.RawMessage `json:"next_episode"`
	LastEpisode   json.RawMessage `json:"last_episode"`
}

// upNextStats leaves the minutes at 0, as they always have been in this file.
type upNextStats struct {
	PlayCount      int `json:"play_count"`
	MinutesLeft    int `json:"minutes_left"`
	MinutesWatched int `json:"minutes_watched"`
}

func (e *exporter) saveUpNext(ctx context.Context, watched []watchedShow, progress []progressShow) error {
	hidden := make(map[int]bool)
	for _, x := range []export{hiddenDropped, hiddenProgressWatched} {
		items, err := e.items(ctx, x)
		if err != nil {
			return err
		}
		shows, err := decodeItems[struct {
			Show showRef `json:"show"`
		}](items)
		if err != nil {
			return fmt.Errorf("parse Trakt hidden shows: %w", err)
		}
		for _, s := range shows {
			hidden[s.Show.IDs.Trakt] = true
		}
	}
	shows, err := upNext(watched, progress, hidden)
	if err != nil {
		return err
	}
	return e.write(upNextPath, shows)
}

func upNext(watched []watchedShow, progress []progressShow, hidden map[int]bool) ([]upNextShow, error) {
	plays := make(map[int]int)
	for _, w := range watched {
		ref, _, err := w.parse()
		if err != nil {
			return nil, err
		}
		plays[ref.IDs.Trakt] = w.Plays
	}
	shows := []upNextShow{}
	for _, p := range progress {
		var ref showRef
		if err := json.Unmarshal(p.Show, &ref); err != nil {
			return nil, fmt.Errorf("parse show: %w", err)
		}
		var next upNextProgress
		if err := json.Unmarshal(p.Progress, &next); err != nil {
			return nil, fmt.Errorf("parse progress of %q: %w", ref.Title, err)
		}
		if hidden[ref.IDs.Trakt] || next.Aired == next.Completed || isNull(next.NextEpisode) {
			continue
		}
		next.Hidden = 0
		next.Stats = upNextStats{PlayCount: plays[ref.IDs.Trakt]}
		shows = append(shows, upNextShow{Show: p.Show, Progress: next})
	}
	return shows, nil
}

func isNull(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}
