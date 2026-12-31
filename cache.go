package main

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// os.UserCacheDir rejects the relative XDG_CACHE_HOME that CI uses.
func defaultCacheDir(getenv func(string) string) string {
	base := getenv("XDG_CACHE_HOME")
	if base == "" {
		base = filepath.Join(getenv("HOME"), ".cache")
	}
	return filepath.Join(base, "trakt-data")
}

type cacheFile struct {
	path string
	age  time.Duration
}

// cacheFiles lists the cache, newest first. Files are dated by when Trakt last
// updated the item, not by when they were fetched.
func cacheFiles(dir string, now time.Time) ([]cacheFile, error) {
	var files []cacheFile
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == dir && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() || filepath.Ext(path) != ".json" {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		files = append(files, cacheFile{path: path, age: now.Sub(info.ModTime())})
		return nil
	})
	slices.SortFunc(files, func(a, b cacheFile) int { return cmp.Compare(a.age, b.age) })
	return files, err
}

func cacheStats(dir string) error {
	files, err := cacheFiles(dir, time.Now())
	if err != nil {
		return err
	}
	if len(files) == 0 {
		slog.Info("cache is empty", "dir", dir)
		return nil
	}
	var total float64
	for _, f := range files {
		total += f.age.Hours()
	}
	days := func(hours float64) string { return fmt.Sprintf("%.1fd", hours/24) }
	percentile := func(p float64) string { return days(files[int(float64(len(files)-1)*p)].age.Hours()) }
	slog.Info("cache stats",
		"files", len(files),
		"mean_age", days(total/float64(len(files))),
		"min_age", percentile(0),
		"median_age", percentile(0.5),
		"p75_age", percentile(0.75),
		"p95_age", percentile(0.95),
		"p99_age", percentile(0.99),
		"max_age", percentile(1),
	)
	return nil
}

// parseAge parses a number of days such as "1d".
func parseAge(s string) (time.Duration, error) {
	if s == "" || s == "0" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
	if err != nil || n < 0 || !strings.HasSuffix(s, "d") {
		return 0, fmt.Errorf("invalid age %q, want days such as 1d", s)
	}
	return time.Duration(n) * 24 * time.Hour, nil
}

// parseLimit resolves a count such as "100" or a percentage such as "1%" of total.
func parseLimit(s string, total int) (int, error) {
	if percent, ok := strings.CutSuffix(s, "%"); ok {
		p, err := strconv.ParseFloat(percent, 64)
		if err != nil || !(p >= 0 && p <= 100) {
			return 0, fmt.Errorf("invalid limit %q, want a percentage from 0%% to 100%%", s)
		}
		return int(float64(total) * p / 100), nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid limit %q, want a count or a percentage", s)
	}
	return min(n, total), nil
}

// pruneCache deletes random files older than minAge, so that the whole cache
// is refreshed over time.
func pruneCache(dir string, minAge time.Duration, limit string, dryRun bool) error {
	files, err := cacheFiles(dir, time.Now())
	if err != nil {
		return err
	}
	files = slices.DeleteFunc(files, func(f cacheFile) bool { return f.age <= minAge })
	n, err := parseLimit(limit, len(files))
	if err != nil {
		return err
	}
	rand.Shuffle(len(files), func(i, j int) { files[i], files[j] = files[j], files[i] })
	for _, f := range files[:n] {
		slog.Debug("pruning", "path", f.path, "age", f.age.Round(time.Second), "dry_run", dryRun)
		if dryRun {
			continue
		}
		if err := os.Remove(f.path); err != nil {
			return err
		}
	}
	slog.Info("pruned cache", "pruned", n, "eligible", len(files), "dry_run", dryRun)
	return nil
}
