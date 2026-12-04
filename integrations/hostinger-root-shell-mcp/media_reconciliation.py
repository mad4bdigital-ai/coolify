"""Portable WordPress media reconciliation planning.

Plans are independent of transport and never copy source attachment IDs.
A stable origin digest lets a remote importer resume without duplicates.
"""
from hashlib import sha256
from pathlib import PurePosixPath
from urllib.parse import urlsplit
import re

MEDIA_EXTENSIONS = {"jpg", "jpeg", "png", "gif", "webp", "avif"}


def media_filename(slug: str, origin_url: str) -> str:
    """Use a short deterministic filename, avoiding WordPress DB insert failures."""
    parsed = urlsplit(origin_url)
    extension = PurePosixPath(parsed.path).suffix.lower().lstrip(".")
    if extension not in MEDIA_EXTENSIONS:
        raise ValueError("unsupported_media_extension")
    safe_slug = re.sub(r"[^a-z0-9-]+", "-", slug.lower()).strip("-")[:64]
    if not safe_slug:
        raise ValueError("invalid_slug")
    return f"{safe_slug}-{sha256(origin_url.encode()).hexdigest()[:16]}.{extension}"


def gallery_plan(source: dict, existing_origins: dict | None = None) -> dict:
    """Build an ordered, deduplicated plan for galleries keyed by term slug.

    existing_origins maps source URLs to destination attachment URLs.
    It is deliberately never a map of numeric source IDs.
    """
    if not isinstance(source, dict):
        raise ValueError("invalid_gallery_source")
    existing_origins = existing_origins or {}
    tasks = {}
    galleries = {}
    for slug, urls in source.items():
        if not isinstance(slug, str) or not isinstance(urls, list):
            raise ValueError("invalid_gallery_entry")
        ordered = []
        for origin in urls:
            if not isinstance(origin, str):
                raise ValueError("invalid_media_url")
            parsed = urlsplit(origin)
            if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError("invalid_media_url")
            name = media_filename(slug, origin)
            key = sha256(origin.encode()).hexdigest()
            if key not in tasks and origin not in existing_origins:
                tasks[key] = {"origin": origin, "filename": name, "sha256": key}
            ordered.append({"origin_sha256": key,
                            "destination_url": existing_origins.get(origin)})
        galleries[slug] = ordered
    return {"contract": "mad4b.media-reconciliation-plan.v1",
            "galleries": galleries, "tasks": list(tasks.values()),
            "unique_downloads": len(tasks),
            "total_references": sum(map(len, galleries.values()))}


def gallery_ready(gallery: list[dict], resolved: dict[str, str]) -> bool:
    """Do not publish a partially migrated gallery or stale source URLs."""
    return all(item["origin_sha256"] in resolved
               and isinstance(resolved[item["origin_sha256"]], str)
               and resolved[item["origin_sha256"]].startswith("https://")
               for item in gallery)
