"""Integration tests for KGX to RDF conversion."""

import tempfile
from pathlib import Path

import duckdb
import pytest


@pytest.fixture
def test_db():
    """Create a test DuckDB with sample data."""
    tmpdir = tempfile.mkdtemp()
    db_path = Path(tmpdir) / "test.duckdb"

    conn = duckdb.connect(str(db_path))
    conn.execute("""
        CREATE TABLE nodes (
            id VARCHAR PRIMARY KEY,
            name VARCHAR,
            category VARCHAR,
            synonym VARCHAR[]
        )
    """)
    conn.execute("""
        INSERT INTO nodes VALUES
            ('MONDO:0000001', 'Test Disease', 'biolink:Disease', ['alias1', 'alias2']),
            ('HGNC:1234', 'Test Gene', 'biolink:Gene', NULL)
    """)

    conn.execute("""
        CREATE TABLE edges (
            id VARCHAR PRIMARY KEY,
            subject VARCHAR,
            predicate VARCHAR,
            object VARCHAR
        )
    """)
    conn.execute("""
        INSERT INTO edges VALUES
            ('uuid:edge1', 'MONDO:0000001', 'biolink:has_phenotype', 'HP:0000001'),
            ('uuid:edge2', 'HGNC:1234', 'biolink:interacts_with', 'HGNC:5678')
    """)
    conn.close()

    yield db_path
    import shutil
    shutil.rmtree(tmpdir, ignore_errors=True)


@pytest.fixture
def prefix_map_file():
    """Create test prefix map."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
        f.write("prefix,namespace,status\n")
        f.write("MONDO,http://purl.obolibrary.org/obo/MONDO_,canonical\n")
        f.write("HGNC,https://identifiers.org/hgnc:,canonical\n")
        f.write("HP,http://purl.obolibrary.org/obo/HP_,canonical\n")
        f.write("biolink,https://w3id.org/biolink/vocab/,canonical\n")
        f.write("uuid,urn:uuid:,canonical\n")
        path = Path(f.name)
    yield path
    path.unlink()


try:
    from kgx2rdf import kgx2rdf as _rust_ext  # noqa: F401

    _has_rust_ext = True
except ImportError:
    _has_rust_ext = False


@pytest.mark.skipif(
    not _has_rust_ext,
    reason="Rust extension not built - run 'maturin develop' first",
)
class TestRdfConverter:
    """Tests that require the built Rust extension."""

    def test_nodes_conversion(self, test_db, prefix_map_file):
        """Test basic node to N-Triples conversion."""
        from kgx2rdf import RdfConverter

        with tempfile.NamedTemporaryFile(suffix=".nt", delete=False) as f:
            output = Path(f.name)

        try:
            with RdfConverter.from_duckdb(test_db, prefix_map_file) as converter:
                count = converter.nodes_to_ntriples(output)

            assert count > 0
            content = output.read_text()

            # Check expected triples present
            assert "http://purl.obolibrary.org/obo/MONDO_0000001" in content
            assert "http://www.w3.org/2000/01/rdf-schema#label" in content
            assert '"Test Disease"' in content
        finally:
            output.unlink()

    def test_edges_conversion(self, test_db, prefix_map_file):
        """Test edge to N-Triples conversion with reification."""
        from kgx2rdf import RdfConverter

        with tempfile.NamedTemporaryFile(suffix=".nt", delete=False) as f:
            output = Path(f.name)

        try:
            with RdfConverter.from_duckdb(test_db, prefix_map_file) as converter:
                count = converter.edges_to_ntriples(output, reify=True)

            assert count > 0
            content = output.read_text()

            # Check for direct triple
            assert "MONDO_0000001" in content
            assert "has_phenotype" in content

            # Check for reification
            assert "rdf-syntax-ns#subject" in content
            assert "rdf-syntax-ns#predicate" in content
            assert "rdf-syntax-ns#object" in content
        finally:
            output.unlink()


class TestConfig:
    """Tests for configuration loading."""

    def test_load_prefix_map(self, prefix_map_file):
        """Test prefix map loading from CSV."""
        from kgx2rdf.config import load_prefix_map

        prefix_map = load_prefix_map(prefix_map_file)

        assert "MONDO" in prefix_map
        assert prefix_map["MONDO"] == "http://purl.obolibrary.org/obo/MONDO_"
        assert "biolink" in prefix_map
        assert prefix_map["biolink"] == "https://w3id.org/biolink/vocab/"

    def test_load_biolink_context(self):
        """Test that biolink context.jsonld provides known prefixes."""
        from kgx2rdf.config import load_biolink_context

        ctx = load_biolink_context()
        # Known biolink prefixes
        assert "MONDO" in ctx
        assert "HP" in ctx
        assert "HGNC" in ctx
        assert "biolink" in ctx
        # Should not include JSON-LD keywords
        assert "@vocab" not in ctx
        assert "@context" not in ctx
        # Values should be URI strings
        assert ctx["MONDO"].startswith("http")

    def test_load_biolink_context_filters_property_defs(self):
        """Test that property definitions (entries with @type but no @prefix) are excluded."""
        from kgx2rdf.config import load_biolink_context

        ctx = load_biolink_context()
        # Property definitions should not be in the prefix map
        # These have @type but no @prefix: true
        assert "_comments" not in ctx

    def test_load_prefixmaps_context(self):
        """Test that prefixmaps merged context returns prefixes."""
        from kgx2rdf.config import load_prefixmaps_context

        ctx = load_prefixmaps_context()
        assert isinstance(ctx, dict)
        assert len(ctx) > 100  # merged context has thousands of entries
        # OBO prefixes should be present
        assert "GO" in ctx
        assert ctx["GO"].startswith("http")

    def test_build_prefix_map_no_csv(self):
        """Test build_prefix_map merges prefixmaps and biolink context."""
        from kgx2rdf.config import build_prefix_map

        pm = build_prefix_map()
        assert "MONDO" in pm
        assert "HP" in pm
        assert "GO" in pm
        assert "biolink" in pm

    def test_build_prefix_map_csv_overrides(self):
        """Test that CSV entries override auto-loaded prefixes."""
        from kgx2rdf.config import build_prefix_map

        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("prefix,namespace\n")
            f.write("MONDO,http://custom.example.org/MONDO_\n")
            csv_path = Path(f.name)

        try:
            pm = build_prefix_map(csv_path=csv_path)
            # CSV should override the biolink/prefixmaps value
            assert pm["MONDO"] == "http://custom.example.org/MONDO_"
            # Other prefixes still present from auto sources
            assert "HP" in pm
        finally:
            csv_path.unlink()

    def test_load_prefix_map_filters_canonical(self):
        """Test that only canonical prefixes are loaded."""
        from kgx2rdf.config import load_prefix_map

        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("prefix,namespace,status\n")
            f.write("MONDO,http://purl.obolibrary.org/obo/MONDO_,canonical\n")
            f.write("MONDO_ALT,http://example.org/mondo/,deprecated\n")
            path = Path(f.name)

        try:
            prefix_map = load_prefix_map(path)
            assert "MONDO" in prefix_map
            assert "MONDO_ALT" not in prefix_map
        finally:
            path.unlink()
