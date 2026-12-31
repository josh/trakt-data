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
	"path"
	"path/filepath"
	"slices"
)

// export is a file that holds a Trakt list as is.
type export struct {
	name     string
	endpoint string
	query    url.Values
}

var (
	history = export{name: "watched-history.json", endpoint: "/sync/history"}
	lists   = export{name: "lists-lists.json", endpoint: "/users/me/lists"}
)

// exports are fetched on every run.
var exports = []export{
	{name: "collection-episodes.json", endpoint: "/sync/collection/episodes"},
	{name: "collection-movies.json", endpoint: "/sync/collection/movies"},
	{name: "collection-shows.json", endpoint: "/sync/collection/shows"},
	{name: "comments-episodes.json", endpoint: "/users/me/comments/all/episodes"},
	{name: "comments-lists.json", endpoint: "/users/me/comments/all/lists"},
	{name: "comments-movies.json", endpoint: "/users/me/comments/all/movies"},
	{name: "comments-seasons.json", endpoint: "/users/me/comments/all/seasons"},
	{name: "comments-shows.json", endpoint: "/users/me/comments/all/shows"},
	{name: "hidden-calendar.json", endpoint: "/users/hidden/calendar"},
	{name: "hidden-progress-collected.json", endpoint: "/users/hidden/progress_collected"},
	{name: "hidden-progress-watched-reset.json", endpoint: "/users/hidden/progress_watched_reset"},
	{name: "hidden-progress-watched.json", endpoint: "/users/hidden/progress_watched"},
	{name: "hidden-recommendations.json", endpoint: "/users/hidden/recommendations"},
	{name: "likes-comments.json", endpoint: "/users/me/likes/comments"},
	{name: "likes-lists.json", endpoint: "/users/me/likes/lists"},
	{name: "lists-collaborations.json", endpoint: "/users/me/lists/collaborations"},
	{name: "lists-favorites.json", endpoint: "/sync/favorites"},
	{name: "lists-watchlist.json", endpoint: "/sync/watchlist", query: url.Values{"sort_by": {"rank"}, "sort_how": {"asc"}}},
	{name: "network-followers-requests.json", endpoint: "/users/requests"},
	{name: "network-followers.json", endpoint: "/users/me/followers"},
	{name: "network-following.json", endpoint: "/users/me/following"},
	{name: "network-friends.json", endpoint: "/users/me/friends"},
	{name: "notes-activities.json", endpoint: "/users/me/notes/activities"},
	{name: "notes-collection_items.json", endpoint: "/users/me/notes/collection_items"},
	{name: "notes-episodes.json", endpoint: "/users/me/notes/episodes"},
	{name: "notes-movies.json", endpoint: "/users/me/notes/movies"},
	{name: "notes-people.json", endpoint: "/users/me/notes/people"},
	{name: "notes-ratings.json", endpoint: "/users/me/notes/ratings"},
	{name: "notes-seasons.json", endpoint: "/users/me/notes/seasons"},
	{name: "notes-shows.json", endpoint: "/users/me/notes/shows"},
	{name: "ratings-episodes.json", endpoint: "/sync/ratings/episodes"},
	{name: "ratings-movies.json", endpoint: "/sync/ratings/movies"},
	{name: "ratings-seasons.json", endpoint: "/sync/ratings/seasons"},
	{name: "ratings-shows.json", endpoint: "/sync/ratings/shows"},
	{name: "watched-movies.json", endpoint: "/sync/watched/movies"},
	{name: "watched-playback.json", endpoint: "/sync/playback"},
	{name: "watched-shows.json", endpoint: "/sync/watched/shows"},
}

const (
	activitiesName = "user-last-activities.json"
	profileName    = "user-profile.json"
	settingsName   = "user-settings.json"
	statsName      = "user-stats.json"
)

type exporter struct {
	trakt   trakt
	dir     string
	exclude []string
}

func (e exporter) excluded(name string) bool {
	return slices.ContainsFunc(e.exclude, func(pattern string) bool {
		ok, _ := path.Match(pattern, name)
		return ok
	})
}

func (e exporter) read(name string, v any) error {
	return readJSON(filepath.Join(e.dir, name), v)
}

func (e exporter) write(name string, v any) error {
	data, err := marshalJSON(v)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return writeChanged(filepath.Join(e.dir, name), data)
}

func (e exporter) save(ctx context.Context, x export) error {
	if e.excluded(x.name) {
		return nil
	}
	items, err := e.trakt.pages(ctx, x.endpoint, x.query)
	if err != nil {
		return err
	}
	return e.write(x.name, items)
}

func (e exporter) run(ctx context.Context) error {
	body, err := e.trakt.get(ctx, "/sync/last_activities", nil)
	if err != nil {
		return err
	}
	var activities lastActivities
	if err := json.Unmarshal(body, &activities); err != nil {
		return fmt.Errorf("parse Trakt last activities: %w", err)
	}
	var previous lastActivities
	if err := e.read(activitiesName, &previous); err != nil && !errors.Is(err, fs.ErrNotExist) {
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
	if err := e.saveSettings(ctx); err != nil {
		return err
	}
	if err := e.saveHistory(ctx, previous, activities); err != nil {
		return err
	}
	// Written last, so a failed run is retried in full.
	return e.write(activitiesName, body)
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
func (e exporter) saveHistory(ctx context.Context, previous, current lastActivities) error {
	body, err := e.trakt.get(ctx, "/users/me/stats", nil)
	if err != nil {
		return err
	}
	var currentStats stats
	if err := json.Unmarshal(body, &currentStats); err != nil {
		return fmt.Errorf("parse Trakt stats: %w", err)
	}
	previousStats := currentStats
	if err := e.read(statsName, &previousStats); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	_, err = os.Stat(filepath.Join(e.dir, history.name))
	if err != nil || previous.Movies != current.Movies || previous.Episodes != current.Episodes || previousStats != currentStats {
		if err := e.save(ctx, history); err != nil {
			return err
		}
	}
	if e.excluded(statsName) {
		return nil
	}
	// Written after the history, so a failed run is retried.
	return e.write(statsName, body)
}

func (e exporter) saveProfile(ctx context.Context) error {
	if e.excluded(profileName) {
		return nil
	}
	body, err := e.trakt.get(ctx, "/users/me", url.Values{"extended": {"full,vip"}})
	if err != nil {
		return err
	}
	return e.write(profileName, body)
}

func (e exporter) saveSettings(ctx context.Context) error {
	if e.excluded(settingsName) {
		return nil
	}
	body, err := e.trakt.get(ctx, "/users/settings", url.Values{"extended": {"browsing,sharing"}})
	if err != nil {
		return err
	}
	if body, err = maskToken(body); err != nil {
		return err
	}
	return e.write(settingsName, body)
}

// maskToken blanks the account token in Trakt's settings, so that the export
// holds no credentials.
func maskToken(settings json.RawMessage) (json.RawMessage, error) {
	var s struct {
		Account struct {
			Token json.RawMessage `json:"token"`
		} `json:"account"`
	}
	if err := json.Unmarshal(settings, &s); err != nil {
		return nil, fmt.Errorf("parse Trakt settings: %w", err)
	}
	switch token := s.Account.Token; {
	case len(token) == 0, bytes.Equal(token, []byte("null")), bytes.Equal(token, []byte(`""`)):
		return settings, nil
	case token[0] != '"':
		return nil, errors.New("parse Trakt settings: account token is not a string")
	default:
		return bytes.ReplaceAll(settings, token, []byte(`""`)), nil
	}
}

type traktList struct {
	IDs struct {
		Trakt int    `json:"trakt"`
		Slug  string `json:"slug"`
	} `json:"ids"`
}

func (l traktList) name() string {
	return fmt.Sprintf("lists-list-%d-%s.json", l.IDs.Trakt, l.IDs.Slug)
}

func (e exporter) saveLists(ctx context.Context) error {
	if e.excluded(lists.name) {
		return nil
	}
	items, err := e.trakt.pages(ctx, lists.endpoint, lists.query)
	if err != nil {
		return err
	}
	current := make(map[string]bool)
	for _, item := range items {
		var l traktList
		if err := json.Unmarshal(item, &l); err != nil {
			return fmt.Errorf("parse Trakt list: %w", err)
		}
		x := export{name: l.name(), endpoint: fmt.Sprintf("/users/me/lists/%d/items", l.IDs.Trakt)}
		if err := e.save(ctx, x); err != nil {
			return err
		}
		current[x.name] = true
	}
	if err := e.write(lists.name, items); err != nil {
		return err
	}

	files, err := filepath.Glob(filepath.Join(e.dir, "lists-list-*.json"))
	if err != nil {
		return err
	}
	for _, file := range files {
		if name := filepath.Base(file); current[name] || e.excluded(name) {
			continue
		}
		slog.Info("deleting old list", "path", file)
		if err := os.Remove(file); err != nil {
			return err
		}
	}
	return nil
}
