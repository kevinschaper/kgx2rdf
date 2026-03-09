"""Configuration utilities for loading prefix maps."""

import csv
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
