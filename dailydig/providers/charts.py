"""Public chart sources for the trending subsystem. All keyless; each returns [{rank, title, artist}].

- apple:   Apple Music RSS "most played" songs per storefront (official JSON feed)
- spotify: Spotify daily Top 200 per country, read from kworb.net (Spotify's own CSV export now needs a login)
- deezer:  Deezer global chart (the API has no per-country chart; it is a weak global signal)
- ytm:     YouTube Music "Daily Top / Trending" chart playlists for the country (via ytmusicapi)

Shazam no longer has a public chart endpoint, so it is not included.
"""
from __future__ import annotations

import html
import re

import httpx

from .base import Provider, ProviderError

_KWORB_ROW = re.compile(
    r'<tr><td class="np">(\d+)</td>.*?<div>(.*?)</div>', re.S)
_TAG = re.compile(r"<[^>]+>")

SOURCES = ("spotify", "apple", "ytm", "deezer")
# trust weights for rank fusion (Spotify/Apple are real consumption charts; Deezer is global-only)
TRUST = {"spotify": 1.0, "apple": 0.9, "ytm": 0.8, "deezer": 0.5}


def parse_kworb(page: str, limit: int = 200) -> list[dict]:
    out = []
    for rank, cell in _KWORB_ROW.findall(page):
        text = html.unescape(_TAG.sub("", cell)).strip()
        artist, sep, title = text.partition(" - ")
        if not sep:
            continue
        title = re.sub(r"\s*\((?:w/|with) .*?\)\s*$", "", title).strip()   # "(w/ X, Y)" -> collaborators
        out.append({"rank": int(rank), "title": title, "artist": artist.strip()})
        if len(out) >= limit:
            break
    return out


class Charts(Provider):
    name = "charts"
    min_interval = 1.0

    async def _text(self, url: str) -> str:
        if self.limiter:
            await self.limiter.wait()
        try:
            r = await self.ctx.http.get(url, timeout=25)
        except httpx.HTTPError as e:
            self._record(False, f"{type(e).__name__}: {e}")
            raise ProviderError(f"charts: {e}") from e
        if r.status_code >= 400:
            self._record(False, f"HTTP {r.status_code}")
            raise ProviderError(f"charts: HTTP {r.status_code} for {url}")
        self._record(True)
        return r.text

    async def spotify(self, region: str, limit: int = 200) -> list[dict]:
        code = "global" if region in ("", "global", "ww") else region.lower()
        return parse_kworb(await self._text(f"https://kworb.net/spotify/country/{code}_daily.html"), limit)

    async def apple(self, region: str, limit: int = 100) -> list[dict]:
        sf = "us" if region in ("", "global", "ww") else region.lower()
        j = await self.get_json(f"https://rss.marketingtools.apple.com/api/v2/{sf}/music/most-played/{limit}/songs.json")
        res = ((j or {}).get("feed") or {}).get("results") or []
        return [{"rank": i + 1, "title": r.get("name", ""), "artist": r.get("artistName", "")}
                for i, r in enumerate(res) if r.get("name") and r.get("artistName")]

    async def deezer(self, region: str, limit: int = 100) -> list[dict]:
        tracks = await self.ctx.deezer.chart_tracks(limit)
        return [{"rank": i + 1, "title": t.get("title", ""), "artist": (t.get("artist") or {}).get("name", ""),
                 "deezer_id": str(t.get("id")) if t.get("id") else None}
                for i, t in enumerate(tracks) if t.get("title")]

    async def ytm(self, region: str, limit: int = 100) -> list[dict]:
        country = "ZZ" if region in ("", "global", "ww") else region.upper()
        charts = await self.ctx.ytm.charts(country)
        pls = [p for p in (charts or {}).get("videos") or [] if p.get("playlistId")]
        pick = next((p for p in pls if "daily top" in (p.get("title") or "").lower()), None) or \
            next((p for p in pls if "trending" in (p.get("title") or "").lower()), None) or (pls[0] if pls else None)
        if not pick:
            return []
        tracks = await self.ctx.ytm.playlist_tracks(pick["playlistId"], limit)
        return [{"rank": i + 1, "title": t["title"], "artist": (t["artists"] or [""])[0], "video_id": t["video_id"]}
                for i, t in enumerate(tracks) if t["artists"]]

    async def fetch(self, source: str, region: str) -> list[dict]:
        if source not in SOURCES:
            raise ValueError(f"unknown chart source {source}")
        return await getattr(self, source)(region)
