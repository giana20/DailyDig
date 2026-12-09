"""Navidrome (Subsonic API) client: stars, library lookups, playlist delivery, scans."""
from __future__ import annotations

import asyncio
import hashlib
import re
import secrets

from rapidfuzz import fuzz

from .models import norm
from .providers.base import Provider, ProviderError


_ARTIST_SPLIT = re.compile(r"\s*(?:,|;|/|&|\+|\bx\b|\band\b|\bfeat\b\.?|\bft\b\.?|\bfeaturing\b|\bwith\b|\bcon\b)\s*",
                           re.I)


def _artist_names(song: dict) -> set[str]:
    """Every normalised artist name a library song is credited to (track artist, album artist, each split part)."""
    raw = [song.get("artist"), song.get("albumArtist"), song.get("displayArtist"), song.get("displayAlbumArtist")]
    raw += [a.get("name") for a in (song.get("artists") or []) if isinstance(a, dict)]
    out: set[str] = set()
    for r in raw:
        if not r:
            continue
        out.add(norm(r))
        out.update(norm(p) for p in _ARTIST_SPLIT.split(r) if p and p.strip())
    out.discard("")
    return out


def song_match(song: dict, n_artist: str, n_title: str) -> float:
    """0-100 score that a library song is the wanted track. Inputs are already `norm()`ed, which drops
    bracketed parts and "feat." tails, so "Title (con X, Y) ≠" and "Title" compare equal."""
    t = fuzz.ratio(norm(song.get("title", "")), n_title)
    if t < 80:
        return 0.0
    names = _artist_names(song)
    a = max((fuzz.ratio(x, n_artist) for x in names), default=0.0)
    return t * 0.6 + a * 0.4


class Navidrome(Provider):
    name = "navidrome"
    min_interval = 0.05

    @property
    def configured(self) -> bool:
        s = self.ctx.settings
        return bool(s.navidrome_url and s.navidrome_user)

    def _auth(self) -> dict:
        s = self.ctx.settings
        salt = secrets.token_hex(6)
        token = hashlib.md5((s.navidrome_pass + salt).encode()).hexdigest()
        return {"u": s.navidrome_user, "t": token, "s": salt, "v": "1.16.1", "c": "dailydig", "f": "json"}

    async def _api(self, endpoint: str, params: dict | None = None) -> dict:
        if not self.configured:
            raise ProviderError("navidrome not configured")
        url = f"{self.ctx.settings.navidrome_url.rstrip('/')}/rest/{endpoint}"
        j = await self.get_json(url, {**self._auth(), **(params or {})})
        resp = (j or {}).get("subsonic-response") or {}
        if resp.get("status") != "ok":
            raise ProviderError(f"navidrome {endpoint}: {resp.get('error') or 'bad response'}")
        return resp

    async def ping(self) -> bool:
        try:
            await self._api("ping")
            return True
        except Exception:
            return False

    async def starred(self) -> list[dict]:
        r = await self._api("getStarred2")
        return ((r.get("starred2") or {}).get("song")) or []

    async def find_song(self, artist: str, title: str) -> dict | None:
        """Best library match for artist/title, or None. Navidrome's search3 only returns songs containing every
        query word, so a library copy tagged differently (no "(con X)" in the title, artist "A, B", symbols)
        would be missed by one literal query: try progressively looser queries and score the hits ourselves."""
        n_artist, n_title = norm(artist), norm(title)
        queries = [f"{artist} {title}", f"{n_artist} {n_title}", n_title]
        seen: set[str] = set()
        for q in queries:
            q = q.strip()
            if len(q) < 3 or q in seen:
                continue
            seen.add(q)
            r = await self._api("search3", {"query": q, "songCount": 20, "artistCount": 0, "albumCount": 0})
            best, best_s = None, 0.0
            for s in ((r.get("searchResult3") or {}).get("song")) or []:
                sc = song_match(s, n_artist, n_title)
                if sc > best_s:
                    best, best_s = s, sc
            if best is not None and best_s >= 85:
                return best
        return None

    async def artist_songs(self, artist: str, limit: int = 60) -> list[dict]:
        """Library songs credited to `artist` (exact match after normalisation)."""
        r = await self._api("search3", {"query": artist, "songCount": limit, "artistCount": 0, "albumCount": 0})
        want = norm(artist)
        return [s for s in ((r.get("searchResult3") or {}).get("song")) or []
                if want in (norm(s.get("artist", "")), norm(s.get("albumArtist") or s.get("displayAlbumArtist") or ""))]

    async def random_songs(self, size: int = 300) -> list[dict]:
        r = await self._api("getRandomSongs", {"size": min(500, size)})
        return ((r.get("randomSongs") or {}).get("song")) or []

    async def playlists(self) -> list[dict]:
        r = await self._api("getPlaylists")
        return ((r.get("playlists") or {}).get("playlist")) or []

    async def sync_playlist(self, name: str, song_ids: list[str]) -> str:
        """Create or fully replace the playlist called `name`."""
        existing = next((p for p in await self.playlists() if p.get("name") == name), None)
        params: dict = {"songId": song_ids}
        if existing:
            params["playlistId"] = existing["id"]
        else:
            params["name"] = name
        r = await self._api("createPlaylist", params)
        return (r.get("playlist") or existing or {}).get("id", "")

    async def start_scan(self, wait: bool = True, timeout: float = 600) -> None:
        await self._api("startScan")
        if not wait:
            return
        waited = 0.0
        while waited < timeout:
            await asyncio.sleep(3)
            waited += 3
            st = (await self._api("getScanStatus")).get("scanStatus") or {}
            if not st.get("scanning"):
                return
