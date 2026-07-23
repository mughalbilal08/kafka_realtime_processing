import json
import os
import pathlib
import requests

CONFIG_PATH = pathlib.Path(__file__).resolve().parents[1] / "config" / "opensky_oauth.json"

def load_oauth_config():
    if not CONFIG_PATH.exists():
        # Allow running purely from environment variables (recommended for secrets).
        return {}
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def _find_first(conf: object, keys: tuple[str, ...]) -> str | None:
    """
    Find the first matching string value for any key in `keys` within a (possibly nested) dict.
    """
    if isinstance(conf, dict):
        for k in keys:
            v = conf.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
        for v in conf.values():
            found = _find_first(v, keys)
            if found:
                return found
    elif isinstance(conf, list):
        for item in conf:
            found = _find_first(item, keys)
            if found:
                return found
    return None

def get_access_token(conf: dict) -> str:
    """
    OpenSky OAuth token flow (client credentials).
    We keep it generic because OpenSky may vary token URL fields per credential file.
    """
    # Prefer env vars to avoid storing secrets on disk.
    token_url = os.getenv("OPENSKY_TOKEN_URL") or _find_first(
        conf,
        ("token_url", "tokenUrl", "oauth_token_url", "token_endpoint", "tokenEndpoint", "token_uri", "tokenUri", "url"),
    )
    client_id = os.getenv("OPENSKY_CLIENT_ID") or _find_first(conf, ("client_id", "clientId", "clientID", "id"))
    client_secret = os.getenv("OPENSKY_CLIENT_SECRET") or _find_first(
        conf, ("client_secret", "clientSecret", "clientSECRET", "secret")
    )

    if not token_url or not client_id or not client_secret:
        found_keys = sorted(list(conf.keys())) if isinstance(conf, dict) else []
        raise ValueError(
            "OpenSky OAuth config is missing required values.\n\n"
            f"Looked for config file at:\n  {CONFIG_PATH}\n\n"
            "Provide credentials using ONE of these options:\n"
            "1) Environment variables (recommended):\n"
            "   - OPENSKY_TOKEN_URL\n"
            "   - OPENSKY_CLIENT_ID\n"
            "   - OPENSKY_CLIENT_SECRET\n\n"
            "2) JSON file (already gitignored): config/opensky_oauth.json\n"
            "   Required fields (common aliases supported, including nested JSON):\n"
            "   - token_url (or tokenUrl / token_endpoint / token_uri / url)\n"
            "   - client_id (or clientId)\n"
            "   - client_secret (or clientSecret)\n\n"
            "Example JSON (fill with your real values):\n"
            '{\n  "token_url": "https://.../oauth/token",\n  "client_id": "YOUR_CLIENT_ID",\n  "client_secret": "YOUR_CLIENT_SECRET"\n}\n\n'
            f"Top-level keys found in your loaded JSON: {found_keys}"
        )

    resp = requests.post(
        token_url,
        data={"grant_type": "client_credentials"},
        auth=(client_id, client_secret),
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    return data["access_token"]

def _get_basic_auth(conf: dict) -> tuple[str, str] | None:
    """
    OpenSky commonly supports HTTP Basic Auth (username/password) for higher rate limits.
    """
    username = os.getenv("OPENSKY_USERNAME") or _find_first(conf, ("username", "user", "email", "login"))
    password = os.getenv("OPENSKY_PASSWORD") or _find_first(conf, ("password", "pass", "secret"))
    if username and password:
        return (username, password)
    return None

def fetch_states(access_token: str | None, basic_auth: tuple[str, str] | None) -> dict:
    url = "https://opensky-network.org/api/states/all"
    headers = {}
    if access_token:
        headers["Authorization"] = f"Bearer {access_token}"

    resp = requests.get(url, headers=headers, auth=basic_auth, timeout=30)
    resp.raise_for_status()
    return resp.json()

def main():
    conf = load_oauth_config()

    # Try OAuth first (if token_url is available); otherwise fall back to Basic Auth or anonymous access.
    token: str | None = None
    basic_auth = _get_basic_auth(conf if isinstance(conf, dict) else {})

    try:
        token = get_access_token(conf)
    except ValueError:
        # Missing OAuth fields: that's fine — we'll attempt basic auth or anonymous.
        token = None

    if not token and not basic_auth:
        print(
            "No OpenSky credentials found (OAuth or Basic Auth). Fetching anonymously (may be rate-limited). "
            "To use Basic Auth, set OPENSKY_USERNAME + OPENSKY_PASSWORD."
        )

    payload = fetch_states(token, basic_auth)

    out_path = pathlib.Path(__file__).resolve().parents[1] / "docs" / "opensky_states_sample.json"
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    # Print quick summary
    print("Saved sample payload to:", out_path)
    print("Keys:", list(payload.keys()))
    states = payload.get("states") or []
    print("states_count:", len(states))
    if states:
        print("first_state_len:", len(states[0]))
        print("first_state_sample:", states[0])

if __name__ == "__main__":
    main()
