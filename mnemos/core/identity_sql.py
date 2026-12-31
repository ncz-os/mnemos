"""SQL identity comparisons that preserve trailing spaces."""

from __future__ import annotations


def identity_comparison(column: str, bind: str, dialect: str, *, operator: str = "=") -> str:
    if dialect == "db2":
        column = f"HEX({column})"
        bind = f"HEX(CAST({bind} AS VARCHAR(4000)))"
    elif dialect in {"mysql", "mariadb"}:
        bind = f"CAST({bind} AS BINARY)"
    return f"{column} {operator} {bind}"
