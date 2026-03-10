"""Configuration utilities for loading prefix maps and resolving the biolink schema."""

import csv
import json
import urllib.request
from pathlib import Path


def load_prefix_map(csv_path: Path) -> dict[str, str]:
    """Load prefix map from merged.monarch.csv format.

    Args:
        csv_path: Path to the CSV file containing prefix mappings.
                  Expected columns: prefix, namespace, status

    Returns:
        Dictionary mapping prefixes to namespace URIs.
    """
    prefix_map = {}
    with open(csv_path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Only use canonical prefixes if status column exists
            if "status" in row:
                if row.get("status") == "canonical":
                    prefix_map[row["prefix"]] = row["namespace"]
            else:
                # If no status column, use all entries
                prefix_map[row["prefix"]] = row["namespace"]
    return prefix_map


def resolve_schema(
    schema_path: str | Path | None = None,
    version: str = "latest",
) -> Path:
    """Resolve the biolink-model.yaml schema path.

    If schema_path is provided, use it directly. Otherwise, download from
    GitHub and cache locally.

    Args:
        schema_path: Explicit path to a biolink-model.yaml file.
        version: Biolink model version tag (e.g. "v4.2.5" or "latest").

    Returns:
        Path to the biolink-model.yaml file.
    """
    if schema_path is not None:
        p = Path(schema_path)
        if not p.exists():
            raise FileNotFoundError(f"Schema file not found: {p}")
        return p

    cache_dir = Path.home() / ".cache" / "kgx2rdf"
    cache_dir.mkdir(parents=True, exist_ok=True)
    cached = cache_dir / f"biolink-model-{version}.yaml"

    if cached.exists():
        return cached

    url = f"https://raw.githubusercontent.com/biolink/biolink-model/{version}/biolink-model.yaml"
    print(f"Downloading biolink-model.yaml ({version}) ...")
    urllib.request.urlretrieve(url, cached)

    # Sanitize: the "latest" branch YAML has stray tab characters that the
    # Rust YAML parser (correctly) rejects.  Replace them with spaces.
    text = cached.read_text()
    if "\t" in text:
        text = text.replace("\t", "    ")
        cached.write_text(text)

    return cached


def resolve_context_jsonld(version: str = "latest") -> Path:
    """Download and cache the biolink context.jsonld for a given version.

    Args:
        version: Biolink model version tag (e.g. "v4.2.5" or "latest").

    Returns:
        Path to the cached context.jsonld file.
    """
    cache_dir = Path.home() / ".cache" / "kgx2rdf"
    cache_dir.mkdir(parents=True, exist_ok=True)
    cached = cache_dir / f"biolink-context-{version}.jsonld"

    if cached.exists():
        return cached

    url = (
        f"https://raw.githubusercontent.com/biolink/biolink-model/{version}/context.jsonld"
    )
    print(f"Downloading biolink context.jsonld ({version}) ...")
    urllib.request.urlretrieve(url, cached)
    return cached


def load_biolink_context(version: str = "latest") -> dict[str, str]:
    """Load prefix mappings from the biolink context.jsonld.

    Extracts simple string prefix entries and object entries with ``@prefix: true``.
    Skips ``@vocab``, ``_comments``, and property definitions (entries with
    ``@type`` but no ``@prefix``).

    Args:
        version: Biolink model version tag.

    Returns:
        Dictionary mapping prefixes to namespace URIs.
    """
    path = resolve_context_jsonld(version)
    with open(path) as f:
        data = json.load(f)

    context = data.get("@context", {})
    prefix_map: dict[str, str] = {}

    for key, value in context.items():
        if key.startswith("@") or key == "_comments":
            continue
        if isinstance(value, str):
            # Simple prefix: "MONDO": "http://purl.obolibrary.org/obo/MONDO_"
            prefix_map[key] = value
        elif isinstance(value, dict) and value.get("@prefix") is True:
            # Object prefix: "MONDO": {"@id": "...", "@prefix": true}
            if "@id" in value:
                prefix_map[key] = value["@id"]

    return prefix_map


def load_prefixmaps_context() -> dict[str, str]:
    """Load the 'merged' prefix context from the prefixmaps package.

    Returns:
        Dictionary mapping prefixes to namespace URIs.
    """
    from prefixmaps import load_context

    ctx = load_context("merged")
    return ctx.as_dict()


def build_prefix_map(
    csv_path: str | Path | None = None,
    biolink_version: str = "latest",
) -> dict[str, str]:
    """Build a merged prefix map from multiple sources.

    Layers (lowest to highest priority):
      1. prefixmaps "merged" context (OBO + bioregistry)
      2. biolink context.jsonld
      3. User-supplied CSV file (optional)

    Args:
        csv_path: Optional path to a prefix map CSV file.
        biolink_version: Biolink model version for context.jsonld.

    Returns:
        Merged dictionary mapping prefixes to namespace URIs.
    """
    prefix_map: dict[str, str] = {}

    # 1. Base: prefixmaps merged context
    prefix_map.update(load_prefixmaps_context())

    # 2. Biolink context.jsonld (higher priority)
    prefix_map.update(load_biolink_context(biolink_version))

    # 3. User CSV (highest priority)
    if csv_path is not None:
        prefix_map.update(load_prefix_map(Path(csv_path)))

    return prefix_map
