"""Helpers around the shared Iceberg REST catalog (pyiceberg client)."""

from __future__ import annotations

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from dfbench.config import NAMESPACES, Settings


def get_catalog(settings: Settings) -> Catalog:
    """Connect to the Iceberg REST catalog.

    Args:
        settings: Benchmark settings (provides the catalog URI).

    Returns:
        A pyiceberg catalog client.
    """
    return load_catalog("lake", type="rest", uri=settings.catalog_uri)


def ensure_namespaces(catalog: Catalog) -> None:
    """Create the raw, models and marts namespaces if they are missing.

    Args:
        catalog: Iceberg catalog client.
    """
    for ns in NAMESPACES:
        catalog.create_namespace_if_not_exists(ns)


def drop_table_if_exists(catalog: Catalog, identifier: str) -> None:
    """Drop a table and its files so every build starts from scratch.

    Args:
        catalog: Iceberg catalog client.
        identifier: ``namespace.table`` identifier.
    """
    try:
        catalog.purge_table(identifier)
    except NoSuchTableError:
        return
    except NotImplementedError:
        catalog.drop_table(identifier)


def normalize_schema(schema: pa.Schema) -> pa.Schema:
    """Make an Arrow schema acceptable to Iceberg.

    Strips Parquet field-id metadata (Iceberg assigns its own ids) and maps Arrow types
    that Iceberg has no equivalent for (view/large strings, small ints, unsigned ints).

    Args:
        schema: Arrow schema produced by an engine or read from Parquet.

    Returns:
        A schema with only Iceberg-compatible types and no field metadata.
    """
    fields = []
    for f in schema:
        t = f.type
        if pa.types.is_string_view(t) or pa.types.is_large_string(t):
            t = pa.string()
        elif pa.types.is_binary_view(t) or pa.types.is_large_binary(t):
            t = pa.binary()
        elif (
            pa.types.is_int8(t)
            or pa.types.is_int16(t)
            or pa.types.is_uint8(t)
            or pa.types.is_uint16(t)
        ):
            t = pa.int32()
        elif pa.types.is_uint32(t) or pa.types.is_uint64(t):
            t = pa.int64()
        fields.append(pa.field(f.name, t, nullable=True))
    return pa.schema(fields)


def create_table(catalog: Catalog, identifier: str, schema: pa.Schema) -> Table:
    """Drop and re-create an unpartitioned Iceberg table.

    Args:
        catalog: Iceberg catalog client.
        identifier: ``namespace.table`` identifier.
        schema: Arrow schema of the new table (normalized first).

    Returns:
        The newly created, empty table.
    """
    drop_table_if_exists(catalog, identifier)
    return catalog.create_table(identifier, schema=normalize_schema(schema))
