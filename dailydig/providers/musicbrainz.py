"""MusicBrainz: canonical identity. 1 req/s, descriptive User-Agent, aggressive caching."""
from __future__ import annotations

from rapidfuzz import fuzz

from ..models import norm
from .base import Provider


SKIP_RELS = {"is person", "tribute", "teacher", "named after", "artistic director"}


class MusicBrainz(Provider):
    name = "musicbrainz"
    min_interval = 1.05
    base_url = "https://musicbrainz.org/ws/2"

    def headers(self) -> dict[str, str]:
        return {"User-Agent": self.ctx.settings.user_agent, "Accept": "application/json"}

    async def search_artist(self, name: str) -> dict | None:
        j = await self.get_json("/artist", {"query": f'artist:"{name}"', "fmt": "json", "limit": 3})
        for a in (j or {}).get("artists") or []:
            if int(a.get("score", 0)) >= 90 and fuzz.ratio(norm(a.get("name", "")), norm(name)) >= 85:
                return {"mbid": a["id"], "name": a["name"]}
        return None

    async def search_recording(self, artist: str, title: str) -> dict | None:
        j = await self.get_json("/recording", {"query": f'recording:"{title}" AND artist:"{artist}"',
                                               "fmt": "json", "limit": 5})
        for r in (j or {}).get("recordings") or []:
            if int(r.get("score", 0)) < 90 or fuzz.ratio(norm(r.get("title", "")), norm(title)) < 88:
                continue
            ac = (r.get("artist-credit") or [{}])[0].get("artist") or {}
            return {"mbid": r["id"], "title": r["title"], "duration_ms": r.get("length"),
                    "artist": ac.get("name") or artist, "artist_mbid": ac.get("id")}
        return None

    async def recording(self, mbid: str) -> dict | None:
        j = await self.get_json(f"/recording/{mbid}", {"inc": "artist-credits+releases", "fmt": "json"})
        if not j:
            return None
        ac = (j.get("artist-credit") or [{}])[0].get("artist") or {}
        rel = (j.get("releases") or [{}])[0]
        return {"mbid": j["id"], "title": j.get("title"), "duration_ms": j.get("length"),
                "artist": ac.get("name"), "artist_mbid": ac.get("id"), "album": rel.get("title"),
                "release_mbid": rel.get("id")}

    async def artist_rels(self, mbid: str) -> list[dict]:
        """Artist-artist relationships: members, side projects, collaborations, subgroups..."""
        j = await self.get_json(f"/artist/{mbid}", {"inc": "artist-rels", "fmt": "json"})
        out = []
        for r in (j or {}).get("relations") or []:
            a = r.get("artist") or {}
            if a.get("id") and a.get("name") and r.get("type") not in SKIP_RELS:
                out.append({"mbid": a["id"], "name": a["name"], "type": r.get("type") or "related"})
        return out

    async def artist_labels(self, mbid: str, limit: int = 40) -> list[dict]:
        """Labels the artist released on (most releases first). Majors are dropped: label-mates on
        a major are not a taste signal."""
        j = await self.get_json("/release", {"artist": mbid, "inc": "labels", "fmt": "json", "limit": limit})
        counts: dict[tuple[str, str], int] = {}
        for rel in (j or {}).get("releases") or []:
            for li in rel.get("label-info") or []:
                lab = li.get("label") or {}
                name = lab.get("name") or ""
                if lab.get("id") and name and "no label" not in name.lower() and "self-released" not in name.lower():
                    counts[(lab["id"], name)] = counts.get((lab["id"], name), 0) + 1
        return [{"mbid": k[0], "name": k[1], "releases": n} for k, n in sorted(counts.items(), key=lambda x: -x[1])]

    async def label_artists(self, label_mbid: str, limit: int = 60, max_label_size: int = 6000) -> list[dict]:
        j = await self.get_json("/release", {"label": label_mbid, "inc": "artist-credits", "fmt": "json",
                                             "limit": limit})
        if not j or int(j.get("release-count") or 0) > max_label_size:
            return []
        counts: dict[tuple[str, str], int] = {}
        titles: dict[str, str] = {}
        for rel in j.get("releases") or []:
            for ac in rel.get("artist-credit") or []:
                a = ac.get("artist") if isinstance(ac, dict) else None
                if a and a.get("id") and a.get("name") and a["name"].lower() != "various artists":
                    counts[(a["id"], a["name"])] = counts.get((a["id"], a["name"]), 0) + 1
                    titles.setdefault(a["id"], rel.get("title") or "")
        return [{"mbid": k[0], "name": k[1], "releases": n, "release": titles.get(k[0])}
                for k, n in sorted(counts.items(), key=lambda x: -x[1])]

    async def release_tracks(self, release_mbid: str) -> list[dict]:
        j = await self.get_json(f"/release/{release_mbid}", {"inc": "recordings", "fmt": "json"})
        out = []
        for medium in (j or {}).get("media") or []:
            for t in medium.get("tracks") or []:
                rec = t.get("recording") or {}
                if rec.get("id") and (rec.get("title") or t.get("title")):
                    out.append({"recording_mbid": rec["id"], "title": rec.get("title") or t["title"],
                                "duration_ms": rec.get("length") or t.get("length")})
        return out

    async def artist_tags(self, mbid: str) -> dict[str, int]:
        j = await self.get_json(f"/artist/{mbid}", {"inc": "tags+genres", "fmt": "json"})
        tags: dict[str, int] = {}
        for t in ((j or {}).get("genres") or []) + ((j or {}).get("tags") or []):
            tags[t["name"].lower()] = max(tags.get(t["name"].lower(), 0), int(t.get("count", 1)))
        return tags
