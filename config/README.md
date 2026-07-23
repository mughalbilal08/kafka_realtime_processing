## Config files (do not commit secrets)

This project expects local-only config files for API credentials. These files are already ignored via `.gitignore`.

### OpenSky OAuth

Create `config/opensky_oauth.json` (local only) with the following shape:

```json
{
  "token_url": "https://.../oauth/token",
  "client_id": "YOUR_CLIENT_ID",
  "client_secret": "YOUR_CLIENT_SECRET"
}
```

Alternatively (recommended), set environment variables instead:

- `OPENSKY_TOKEN_URL`
- `OPENSKY_CLIENT_ID`
- `OPENSKY_CLIENT_SECRET`

### OpenSky Basic Auth (often easier)

OpenSky commonly uses HTTP Basic Auth (username/password) for higher rate limits on API calls.
You can set these environment variables (recommended):

- `OPENSKY_USERNAME`
- `OPENSKY_PASSWORD`
