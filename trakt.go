package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultTraktURL = "https://api.trakt.tv"
	traktPageLimit  = 250
	maxAttempts     = 5
	requestTimeout  = time.Minute
)

type statusError struct {
	method     string
	url        string
	status     int
	retryAfter time.Duration
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d", e.method, e.url, e.status)
}

func (e *statusError) retryable() bool {
	switch e.status {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	}
	return e.status >= 500
}

func isNotFound(err error) bool {
	se, ok := errors.AsType[*statusError](err)
	return ok && se.status == http.StatusNotFound
}

func fetch(req *http.Request) ([]byte, http.Header, error) {
	for attempt := 1; ; attempt++ {
		start := time.Now()
		body, header, status, err := fetchOnce(req)
		slog.Debug("http request",
			"method", req.Method,
			"url", req.URL.Redacted(),
			"attempt", attempt,
			"status", status,
			"bytes", len(body),
			"duration", since(start),
		)
		if err == nil {
			return body, header, nil
		}
		se, isStatus := errors.AsType[*statusError](err)
		if (isStatus && !se.retryable()) || attempt == maxAttempts || req.Context().Err() != nil {
			return nil, nil, err
		}
		delay := time.Second << (attempt - 1)
		if isStatus && se.retryAfter > 0 {
			delay = se.retryAfter
		}
		slog.Warn("retrying http request",
			"method", req.Method,
			"url", req.URL.Redacted(),
			"attempt", attempt,
			"delay", delay,
			"err", err,
		)
		select {
		case <-time.After(delay):
		case <-req.Context().Done():
			return nil, nil, req.Context().Err()
		}
	}
}

func fetchOnce(req *http.Request) ([]byte, http.Header, int, error) {
	ctx, cancel := context.WithTimeout(req.Context(), requestTimeout)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.Clone(ctx))
	if err != nil {
		return nil, nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		se := &statusError{method: req.Method, url: req.URL.Redacted(), status: resp.StatusCode}
		if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs > 0 {
			se.retryAfter = time.Duration(secs) * time.Second
		}
		return body, resp.Header, resp.StatusCode, se
	}
	return body, resp.Header, resp.StatusCode, nil
}

type trakt struct {
	baseURL     string
	clientID    string
	accessToken string
}

func (t trakt) request(ctx context.Context, path string, query url.Values) ([]byte, http.Header, error) {
	u := strings.TrimRight(t.baseURL, "/") + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "trakt-data/"+Version)
	req.Header.Set("trakt-api-version", "2")
	if t.clientID != "" {
		req.Header.Set("trakt-api-key", t.clientID)
	}
	if t.accessToken != "" {
		req.Header.Set("Authorization", "Bearer "+t.accessToken)
	}
	return fetch(req)
}

// get returns the body of an endpoint that isn't paginated.
func (t trakt) get(ctx context.Context, path string, query url.Values) (json.RawMessage, error) {
	body, header, err := t.request(ctx, path, query)
	if err != nil {
		return nil, err
	}
	if n, _ := strconv.Atoi(header.Get("X-Pagination-Page-Count")); n > 1 {
		return nil, fmt.Errorf("Trakt %s: unexpected paginated response", path)
	}
	if !json.Valid(body) {
		return nil, fmt.Errorf("Trakt %s: response is not JSON", path)
	}
	return body, nil
}

// pages returns the items of every page, as Trakt sent them.
func (t trakt) pages(ctx context.Context, path string, query url.Values) ([]json.RawMessage, error) {
	start := time.Now()
	q := url.Values{}
	maps.Copy(q, query)
	q.Set("limit", strconv.Itoa(traktPageLimit))
	items := []json.RawMessage{}
	pageCount, itemCount := 1, -1
	for page := 1; page <= pageCount; page++ {
		q.Set("page", strconv.Itoa(page))
		body, header, err := t.request(ctx, path, q)
		if err != nil {
			return nil, err
		}
		var batch []json.RawMessage
		if err := json.Unmarshal(body, &batch); err != nil {
			return nil, fmt.Errorf("parse Trakt %s: %w", path, err)
		}
		items = append(items, batch...)
		if n, err := strconv.Atoi(header.Get("X-Pagination-Page-Count")); err == nil {
			pageCount = n
		} else if page > 1 {
			return nil, fmt.Errorf("Trakt %s: page %d has no pagination headers", path, page)
		}
		if n, err := strconv.Atoi(header.Get("X-Pagination-Item-Count")); err == nil {
			itemCount = n
		}
	}
	// Trakt's count can differ between pages of one listing, so it is only a hint.
	if itemCount >= 0 && itemCount != len(items) {
		slog.Warn("unexpected Trakt item count", "path", path, "items", len(items), "expected", itemCount)
	}
	slog.Info("fetched Trakt items", "path", path, "items", len(items), "pages", pageCount, "duration", since(start))
	return items, nil
}

// decodeItems parses the fields of T out of raw items.
func decodeItems[T any](items []json.RawMessage) ([]T, error) {
	out := make([]T, len(items))
	for i, item := range items {
		if err := json.Unmarshal(item, &out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}
