from __future__ import annotations

import requests


class DistroFSClient:
    def __init__(self, master: str) -> None:
        self.master = master.rstrip("/")

    def status(self) -> dict:
        resp = requests.get(f"{self.master}/v1/status", timeout=10)
        resp.raise_for_status()
        return resp.json()
