"""Tests for Arrow -> Iceberg schema normalization."""

import pyarrow as pa

from dfbench.catalog import normalize_schema


def test_normalize_schema_maps_unsupported_types_and_strips_metadata() -> None:
    """View/large strings and small/unsigned ints map to Iceberg types; field ids are dropped."""
    schema = pa.schema(
        [
            pa.field("a", pa.string_view(), metadata={b"PARQUET:field_id": b"1"}),
            pa.field("b", pa.large_string()),
            pa.field("c", pa.int16()),
            pa.field("d", pa.uint64()),
            pa.field("e", pa.decimal128(25, 2), nullable=False),
        ]
    )
    out = normalize_schema(schema)
    assert out.types == [pa.string(), pa.string(), pa.int32(), pa.int64(), pa.decimal128(25, 2)]
    assert all(f.metadata is None and f.nullable for f in out)
