"""High-level API for converting KGX-shaped data to RDF N-Triples."""

from pathlib import Path
from typing import Optional

from .config import build_prefix_map, resolve_schema

# Import the Rust module (built by maturin)
try:
    from .kgx2rdf import edges_to_ntriples as _edges_to_ntriples
    from .kgx2rdf import nodes_to_ntriples as _nodes_to_ntriples
except ImportError:
    # Allow import during development/testing without built extension
    _nodes_to_ntriples = None
    _edges_to_ntriples = None


class RdfConverter:
    """Convert KGX-shaped data to N-Triples RDF."""

    def __init__(
        self,
        prefix_map: dict[str, str],
        schema_path: Optional[str | Path] = None,
        biolink_version: str = "latest",
    ):
        self.prefix_map = prefix_map
        self._schema_path = resolve_schema(schema_path, biolink_version)
        self._conn = None
        self._node_batches = None
        self._edge_batches = None

    @classmethod
    def from_duckdb(
        cls,
        db_path: str | Path,
        prefix_map_path: Optional[str | Path] = None,
        schema_path: Optional[str | Path] = None,
        biolink_version: str = "latest",
    ) -> "RdfConverter":
        """Create converter from a DuckDB file and optional prefix map CSV."""
        import duckdb

        prefix_map = build_prefix_map(csv_path=prefix_map_path, biolink_version=biolink_version)
        conv = cls(prefix_map, schema_path, biolink_version)
        conv._conn = duckdb.connect(str(db_path), read_only=True)
        return conv

    @classmethod
    def from_polars(
        cls,
        nodes_df,
        edges_df,
        prefix_map: dict[str, str],
        schema_path: Optional[str | Path] = None,
        biolink_version: str = "latest",
    ) -> "RdfConverter":
        """Create converter from Polars DataFrames."""
        conv = cls(prefix_map, schema_path, biolink_version)
        if nodes_df is not None:
            conv._node_batches = nodes_df.to_arrow().to_batches()
        if edges_df is not None:
            conv._edge_batches = edges_df.to_arrow().to_batches()
        return conv

    def _get_node_batches(self, batch_size: int = 100_000):
        if self._node_batches is not None:
            return self._node_batches
        if self._conn is not None:
            result = self._conn.execute("SELECT * FROM nodes")
            table = result.fetch_arrow_table()
            return table.to_batches(max_chunksize=batch_size)
        raise RuntimeError("No data source configured. Use from_duckdb() or from_polars().")

    def _get_edge_batches(self, batch_size: int = 100_000):
        if self._edge_batches is not None:
            return self._edge_batches
        if self._conn is not None:
            result = self._conn.execute("SELECT * FROM edges")
            table = result.fetch_arrow_table()
            return table.to_batches(max_chunksize=batch_size)
        raise RuntimeError("No data source configured. Use from_duckdb() or from_polars().")

    def nodes_to_ntriples(
        self,
        output_path: str | Path,
        batch_size: int = 100_000,
    ) -> int:
        """Convert nodes to N-Triples.

        Args:
            output_path: Output file path (.nt or .nt.gz)
            batch_size: Arrow batch size for processing

        Returns:
            Number of triples written
        """
        if _nodes_to_ntriples is None:
            raise RuntimeError(
                "Rust extension not built. Run 'maturin develop' to build."
            )

        batches = self._get_node_batches(batch_size)
        return _nodes_to_ntriples(
            batches,
            self.prefix_map,
            Path(output_path),
            self._schema_path,
        )

    def edges_to_ntriples(
        self,
        output_path: str | Path,
        reify: bool = True,
        batch_size: int = 100_000,
    ) -> int:
        """Convert edges to N-Triples with optional reification.

        Args:
            output_path: Output file path (.nt or .nt.gz)
            reify: Whether to create reified statements for edge properties
            batch_size: Arrow batch size for processing

        Returns:
            Number of triples written
        """
        if _edges_to_ntriples is None:
            raise RuntimeError(
                "Rust extension not built. Run 'maturin develop' to build."
            )

        batches = self._get_edge_batches(batch_size)
        return _edges_to_ntriples(
            batches,
            self.prefix_map,
            Path(output_path),
            self._schema_path,
            reify,
        )

    def convert_all(
        self,
        output_path: str | Path,
        reify_edges: bool = True,
    ) -> int:
        """Convert both nodes and edges to a single N-Triples file.

        Args:
            output_path: Output file path (.nt or .nt.gz)
            reify_edges: Whether to reify edge properties

        Returns:
            Total number of triples written
        """
        import gzip
        import tempfile

        output = Path(output_path)

        with tempfile.TemporaryDirectory() as tmpdir:
            nodes_tmp = Path(tmpdir) / "nodes.nt"
            edges_tmp = Path(tmpdir) / "edges.nt"

            node_count = self.nodes_to_ntriples(nodes_tmp)
            edge_count = self.edges_to_ntriples(edges_tmp, reify=reify_edges)

            if output.suffix == ".gz" or str(output).endswith(".nt.gz"):
                with gzip.open(output, "wt") as gz:
                    with open(nodes_tmp) as f:
                        gz.write(f.read())
                    with open(edges_tmp) as f:
                        gz.write(f.read())
            else:
                with open(output, "wb") as out:
                    with open(nodes_tmp, "rb") as f:
                        out.write(f.read())
                    with open(edges_tmp, "rb") as f:
                        out.write(f.read())

            return node_count + edge_count

    def close(self):
        """Close the database connection."""
        if self._conn:
            self._conn.close()
            self._conn = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
