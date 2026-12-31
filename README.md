# trakt-data

Export **your** Trakt history, ratings, collection and lists as JSON, with Prometheus metrics

## Usage

```sh
go install github.com/josh/trakt-data@latest
export TRAKT_CLIENT_ID=...
export TRAKT_ACCESS_TOKEN=...
trakt-data export -output-dir data
trakt-data metrics -output-dir data
```

| Command | Description |
| --- | --- |
| `export` | Export Trakt data as JSON to the output directory. Files that didn't change are left alone. |
| `metrics` | Write `metrics.prom` from the exported data. Details of each movie and show come from Trakt and are cached. |
| `cache-stats` | Log the age of the media cache. |
| `prune-cache` | Delete some old files from the media cache at random, so that details are refreshed over time. |

## Configuration

Flags go before or after the command and take precedence over the environment.

| Environment variable | Flag | Description |
| --- | --- | --- |
| `TRAKT_CLIENT_ID` | `-trakt-client-id` | Trakt OAuth client ID. |
| `TRAKT_ACCESS_TOKEN` | `-trakt-access-token` | Trakt API access token. Trakt access tokens expire, so keep it refreshed. |
| `TRAKT_API_URL` | `-trakt-api-url` | Trakt API base URL. Defaults to `https://api.trakt.tv`. |
| `OUTPUT_DIR` | `-output-dir` | Directory of the exported data. Required by `export` and `metrics`. |
| `TRAKT_DATA_EXCLUDE` | `-exclude` | Paths to leave out of the export, separated by colons, such as `comments/:likes/`. |
| | `-cache-dir` | Media cache directory. Defaults to `$XDG_CACHE_HOME/trakt-data`. |
| `TRAKT_DATA_CACHE_MIN_AGE` | `-min-age` | Only prune cache files older than this. Defaults to `1d`. |
| `TRAKT_DATA_CACHE_LIMIT` | `-limit` | Number or percentage of those files to prune. Defaults to `1%`. |
| | `-dry-run`, `-n` | Show what `prune-cache` would delete without deleting it. |
| `VERBOSE` | `-verbose`, `-v` | Enable verbose logging. |
| | `-version`, `-V` | Print the version. |

## Output

Each file holds a list as Trakt returns it, with all pages in one file. These files are different:

- `user/profile.json` has only a few fields, because the export may be public.
- `watched/progress-shows.json` has the progress of every watched show. A show is fetched again after a play, or after a new episode airs.
- `watched/up-next.json` is derived from the progress, without hidden and dropped shows.

`watched/history.json` is only fetched again after plays were added or removed. Everything else is fetched on every run.

## Custom API endpoint

`TRAKT_API_URL` can point at an authenticating proxy that adds `trakt-api-key: <client id>` and `Authorization: Bearer <access token>` to each request, so the job itself never holds them. `TRAKT_CLIENT_ID` and `TRAKT_ACCESS_TOKEN` are then optional, and refreshing the access token is the proxy's job. Any credential that is set is still sent.

```sh
TRAKT_API_URL=http://trakt-proxy.example trakt-data export -output-dir data
```
