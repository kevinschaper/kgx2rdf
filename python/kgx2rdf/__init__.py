"""KGX to RDF converter using Rust for high-performance processing."""

from .kgx2rdf import nodes_to_ntriples, edges_to_ntriples  # Arrow-level API
from .converter import RdfConverter
from .config import build_prefix_map, load_prefix_map, resolve_schema

__all__ = ["RdfConverter", "build_prefix_map", "load_prefix_map", "resolve_schema", "nodes_to_ntriples", "edges_to_ntriples"]
