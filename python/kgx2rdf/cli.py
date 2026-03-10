"""Command-line interface for KGX to RDF conversion."""

import argparse
import time
from pathlib import Path

from .converter import RdfConverter


def main():
    """Main entry point for the CLI."""
    parser = argparse.ArgumentParser(
        description="Convert KGX DuckDB to RDF N-Triples",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Convert entire database (prefixes loaded automatically)
  kgx2rdf monarch-kg.duckdb output.nt

  # Convert with custom prefix overrides
  kgx2rdf monarch-kg.duckdb output.nt -p prefixes.csv

  # Convert only nodes
  kgx2rdf monarch-kg.duckdb nodes.nt --nodes-only

  # Convert edges without reification
  kgx2rdf monarch-kg.duckdb edges.nt --edges-only --no-reify

  # Output gzipped file
  kgx2rdf monarch-kg.duckdb output.nt.gz

  # Use a specific biolink model version
  kgx2rdf monarch-kg.duckdb output.nt --biolink-version v4.2.5
""",
    )
    parser.add_argument("db_path", type=Path, help="Path to DuckDB database")
    parser.add_argument("output", type=Path, help="Output N-Triples file (.nt or .nt.gz)")
    parser.add_argument(
        "--prefix-map",
        "-p",
        type=Path,
        default=None,
        help="Optional prefix map CSV (overrides auto-loaded prefixes)",
    )
    parser.add_argument(
        "--schema",
        "-s",
        type=Path,
        help="Path to biolink-model.yaml (downloaded automatically if not provided)",
    )
    parser.add_argument(
        "--biolink-version",
        default="latest",
        help="Biolink model version to download (default: latest)",
    )
    parser.add_argument(
        "--nodes-only",
        action="store_true",
        help="Only convert nodes table",
    )
    parser.add_argument(
        "--edges-only",
        action="store_true",
        help="Only convert edges table",
    )
    parser.add_argument(
        "--no-reify",
        action="store_true",
        help="Skip edge reification (only emit direct triples)",
    )

    args = parser.parse_args()

    if args.nodes_only and args.edges_only:
        parser.error("--nodes-only and --edges-only are mutually exclusive")

    start = time.time()

    with RdfConverter.from_duckdb(
        args.db_path,
        prefix_map_path=args.prefix_map,
        schema_path=args.schema,
        biolink_version=args.biolink_version,
    ) as converter:
        if args.nodes_only:
            count = converter.nodes_to_ntriples(args.output)
            entity_type = "node"
        elif args.edges_only:
            count = converter.edges_to_ntriples(args.output, reify=not args.no_reify)
            entity_type = "edge"
        else:
            count = converter.convert_all(args.output, reify_edges=not args.no_reify)
            entity_type = "total"

    elapsed = time.time() - start
    rate = count / elapsed if elapsed > 0 else 0

    print(f"Wrote {count:,} {entity_type} triples in {elapsed:.2f}s ({rate:,.0f} triples/sec)")


if __name__ == "__main__":
    main()
