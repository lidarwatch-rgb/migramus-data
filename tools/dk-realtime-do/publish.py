#!/usr/bin/env python3
"""Publish the dk-realtime-do Worker sources to tools/dk-realtime-do/
in the migramus-data repo (Git Data API, same pattern as the
larmkoll-push/reskoll-push publish scripts). Cloudflare Workers Builds
deploys from that directory once the Worker is connected in the
dashboard (see README.md).

NOTE: wrangler.toml carries only non-secret identifiers (tenant/client
ids + the 11 subscription GUIDs). The one secret —
DK_SIRI_CLIENT_SECRET — is never in these files; Petri pastes it
himself in the Cloudflare dashboard.

Usage: python3 publish.py [--dry-run]
"""
import base64
import json
import os
import sys
import urllib.request

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import add_surrogate_to_request, read_json_response

CONNECTOR = "custom.github"
HOST = "api.github.com"
BASE = "https://api.github.com"
OWNER = "lidarwatch-rgb"
REPO = "migramus-data"

HERE = os.path.dirname(os.path.abspath(__file__))
FILES = ["worker.js", "wrangler.toml", "package.json", "generate.mjs", "README.md",
         "publish.py"]
PREFIX = "tools/dk-realtime-do"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused, verify the endpoint")


OPENER = urllib.request.build_opener(NoRedirect())


def api(method, path, payload=None):
    url = BASE + path
    data = None
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "muse-dk-realtime-publish",
    }
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    add_surrogate_to_request(request, CONNECTOR, allowed_hosts=[HOST])
    auth = request.get_header("Authorization") or ""
    if not (auth.startswith("Bearer ") and len(auth) > 12):
        raise RuntimeError("credential surrogate was not applied; aborting")
    try:
        with OPENER.open(request, timeout=300) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        raise RuntimeError(f"{method} {path} -> HTTP {e.code}: {body[:500]}")


def main():
    dry = '--dry-run' in sys.argv
    paths = []
    for name in FILES:
        p = os.path.join(HERE, name)
        if not os.path.exists(p):
            raise SystemExit(f'missing {p}')
        paths.append((name, p))
        print(f'{name}: {os.path.getsize(p):,} bytes')
    if dry:
        print('dry run — nothing pushed')
        return
    status, ref = api('GET', f'/repos/{OWNER}/{REPO}/git/ref/heads/main')
    head_sha = ref['object']['sha']
    status, head = api('GET', f'/repos/{OWNER}/{REPO}/git/commits/{head_sha}')
    base_tree = head['tree']['sha']
    tree_entries = []
    for name, p in paths:
        with open(p, 'rb') as fh:
            content = base64.b64encode(fh.read()).decode('ascii')
        status, blob = api('POST', f'/repos/{OWNER}/{REPO}/git/blobs',
                           {'content': content, 'encoding': 'base64'})
        tree_entries.append({'path': f'{PREFIX}/{name}', 'mode': '100644',
                             'type': 'blob', 'sha': blob['sha']})
    status, tree = api('POST', f'/repos/{OWNER}/{REPO}/git/trees',
                       {'base_tree': base_tree, 'tree': tree_entries})
    status, commit = api('POST', f'/repos/{OWNER}/{REPO}/git/commits',
                         {'message': 'dk-realtime-do: handshake phase tracing in /status, opened-gated socket transport, attach field fix',
                          'tree': tree['sha'], 'parents': [head_sha]})
    status, updated = api('PATCH', f'/repos/{OWNER}/{REPO}/git/refs/heads/main',
                          {'sha': commit['sha']})
    print('committed:', commit['sha'])


if __name__ == '__main__':
    main()
