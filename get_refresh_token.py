#!/usr/bin/env python3
"""One-time helper to create a YouTube upload refresh token."""

import getpass
import os
from urllib.parse import parse_qs, unquote, urlencode, urlparse

import requests

AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
TOKEN_URL = "https://oauth2.googleapis.com/token"
SCOPE = "https://www.googleapis.com/auth/youtube.upload"
REDIRECT_URI = "http://127.0.0.1:8080"


def read_setting(env_name, prompt, secret=False):
    value = os.getenv(env_name, "").strip()
    if value:
        return value

    prompt_fn = getpass.getpass if secret else input
    value = prompt_fn(prompt).strip()
    if not value:
        raise SystemExit("Missing required value for %s." % env_name)
    return value


def build_auth_url(client_id):
    params = {
        "client_id": client_id,
        "redirect_uri": REDIRECT_URI,
        "response_type": "code",
        "scope": SCOPE,
        "access_type": "offline",
        "prompt": "consent",
    }
    return AUTH_URL + "?" + urlencode(params)


def extract_code(value):
    value = value.strip()
    if not value:
        return ""

    if "code=" in value:
        if value.startswith(("http://", "https://")):
            query = urlparse(value).query
        else:
            query = value.lstrip("?")
        codes = parse_qs(query).get("code")
        if codes:
            return codes[0].strip()
    return unquote(value)


def main():
    client_id = read_setting(
        "YT_CLIENT_ID",
        "Paste your OAuth client ID: ",
    )
    client_secret = read_setting(
        "YT_CLIENT_SECRET",
        "Paste your OAuth client secret (hidden): ",
        secret=True,
    )

    print("\n1. Open this URL in a browser and sign in with the YouTube channel account:")
    print(build_auth_url(client_id))
    print(
        "\n2. After approval, the browser redirects to 127.0.0.1:8080. "
        "The page may fail to load. That is expected."
    )
    print(
        "   Copy the full URL from the address bar, or copy only the code parameter."
    )
    pasted = input("\nPaste the full redirect URL or the authorization code: ").strip()
    code = extract_code(pasted)
    if not code:
        raise SystemExit("No authorization code was provided.")

    try:
        response = requests.post(
            TOKEN_URL,
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code,
                "grant_type": "authorization_code",
                "redirect_uri": REDIRECT_URI,
            },
            timeout=60,
        )
    except requests.RequestException as exc:
        raise SystemExit("Token request failed: %s" % exc)

    if response.status_code != 200:
        print("Token exchange failed (%s):" % response.status_code)
        print(response.text)
        return 1

    payload = response.json()
    refresh_token = payload.get("refresh_token", "").strip()
    if not refresh_token:
        print("Google did not return a refresh_token.")
        print(
            "Re-run the helper and approve offline access with prompt=consent."
        )
        return 1

    print("\nRefresh token:")
    print(refresh_token)
    print(
        "\nAdd this as GitHub Secret YT_REFRESH_TOKEN. Keep it private."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
