"""Nested struct field order in load_data.SCHEMAS equals the STRUCT<...> in schemas/<table>.sql.

The load transaction's INSERT ... SELECT matches STRUCT fields by position, so a swapped
pair loads silently under the wrong names when the types agree (n_biosamples_bound and
n_biosamples_tested are both INT64).
"""

import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import load_data  # noqa: E402

_STRUCT = re.compile(r"^\s*(\w+)\s+ARRAY<STRUCT<\n(.*?)\n\s*>>", re.M | re.S)
_FIELD = re.compile(r"^\s*(\w+)\s+[A-Z0-9]+\b", re.M)


def _ddl_structs(table):
    ddl = (ROOT / "schemas" / f"{table}.sql").read_text()
    return {name: _FIELD.findall(body) for name, body in _STRUCT.findall(ddl)}


def _nested_cases():
    return [
        (table, field.name)
        for table in sorted(load_data.JSON_SCHEMAS & load_data.SCHEMAS.keys())
        for field in load_data.SCHEMAS[table]
        if field.fields
    ]


def test_nested_structs_are_covered():
    assert {"ccre.activity", "ccre.tfs", "ccre_gene_links.biosamples"} <= {
        f"{t}.{f}" for t, f in _nested_cases()
    }


@pytest.mark.parametrize("table,column", _nested_cases())
def test_struct_field_order_matches_ddl(table, column):
    declared = _ddl_structs(table)[column]
    loaded = [f.name for f in next(f for f in load_data.SCHEMAS[table] if f.name == column).fields]
    assert loaded == declared
