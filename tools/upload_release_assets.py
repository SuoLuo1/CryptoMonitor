#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import os
import subprocess
import urllib.parse
from pathlib import Path

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def main():
    url = subprocess.check_output(['git', 'remote', 'get-url', 'origin'], cwd=PROJECT_ROOT, text=True).strip()
    u = urllib.parse.urlparse(url)
    token = u.username or u.password
    H = {'Authorization': 'Bearer ' + token, 'Accept': 'application/vnd.github+json'}
    RID = 504306245
    REPO = 'SuoLuo1/CryptoMonitor'
    files = [
        PROJECT_ROOT / "pump_1h.sqlite3.zst",
        PROJECT_ROOT / "backtest_interval" / "klines_5m.sqlite3.zst",
    ]

    # list existing
    r = requests.get(f'https://api.github.com/repos/{REPO}/releases/{RID}', headers=H, timeout=30)
    existing = {a['name']: a['id'] for a in r.json().get('assets', [])}
    print('existing', existing, flush=True)

    for path in files:
        name = os.path.basename(path)
        size = os.path.getsize(path)
        if name in existing:
            print('already uploaded', name, flush=True); continue
        print(f'uploading {name} {size/1e6:.1f} MB ...', flush=True)
        with open(path, 'rb') as f:
            r = requests.post(
                f'https://uploads.github.com/repos/{REPO}/releases/{RID}/assets?name={urllib.parse.quote(name)}',
                headers={**H, 'Content-Type': 'application/octet-stream', 'Content-Length': str(size)},
                data=f, timeout=(30, 1800))
        print('status', r.status_code, r.text[:200], flush=True)

    r = requests.get(f'https://api.github.com/repos/{REPO}/releases/{RID}', headers=H, timeout=30)
    for a in r.json().get('assets', []):
        print('asset', a['name'], a['size'], a['browser_download_url'], flush=True)


if __name__ == "__main__":
    main()
