"""KGX to RDF converter using Rust for high-performance processing."""

from .kgx2rdf import nodes_to_ntriples, edges_to_ntriples  # Arrow-level API
from .converter import RdfConverter
from .config import load_prefix_map

__all__ = ["RdfConverter", "load_prefix_map", "nodes_to_ntriples", "edges_to_ntriples"]
