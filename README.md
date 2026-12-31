# trakt-data

Export **your** Trakt history, ratings, collection and lists as JSON, like the export that Trakt offers for download

## Usage

```sh
go install github.com/josh/trakt-data@latest
export TRAKT_CLIENT_ID=...
export TRAKT_ACCESS_TOKEN=...
trakt-data export -output-dir data
```

Files that didn't change are left alone.

## Configuration

Flags go before or after the command and take precedence over the environment.

| Environment variable | Flag | Description |
| --- | --- | --- |
| `TRAKT_CLIENT_ID` | `-trakt-client-id` | Trakt OAuth client ID. |
| `TRAKT_ACCESS_TOKEN` | `-trakt-access-token` | Trakt API access token. Trakt access tokens expire, so keep it refreshed. |
| `TRAKT_API_URL` | `-trakt-api-url` | Trakt API base URL. Defaults to `https://api.trakt.tv`. |
| `OUTPUT_DIR` | `-output-dir` | Directory of the exported data. Required. |
| `TRAKT_DATA_EXCLUDE` | `-exclude` | Files to leave out of the export, as patterns separated by colons, such as `comments-*:user-settings.json`. |
| `VERBOSE` | `-verbose`, `-v` | Enable verbose logging. |
| | `-version`, `-V` | Print the version. |

## Output

The files have the names and contents of [Trakt's own export](https://trakt.tv/settings/data), with these differences:

- A list that Trakt splits into numbered files, such as `watched-history-1.json`, is one file here: `watched-history.json`.
- `user-settings.json` has an empty `account.token`, so the export holds no credentials. It has no `user.email` or `user.dob` unless the API returns them.

The export holds personal data, such as your profile, settings and followers. Leave files out with `-exclude` before you publish it.

`watched-history.json` is only fetched again after plays were added or removed. Everything else is fetched on every run.

## Custom API endpoint

`TRAKT_API_URL` can point at an authenticating proxy that adds `trakt-api-key: <client id>` and `Authorization: Bearer <access token>` to each request, so the job itself never holds them. `TRAKT_CLIENT_ID` and `TRAKT_ACCESS_TOKEN` are then optional, and refreshing the access token is the proxy's job. Any credential that is set is still sent.

```sh
TRAKT_API_URL=http://trakt-proxy.example trakt-data export -output-dir data
```
