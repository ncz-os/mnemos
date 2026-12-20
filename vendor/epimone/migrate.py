"""Render backend-native migration templates and split SQL for driver execution."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterator, Mapping
from pathlib import Path

from .backends import normalize_backend


def render_migration_sql(
    path: Path | Mapping[str, Path],
    *,
    backend: str,
    substitutions: Mapping[str, str | int] | None = None,
) -> str:
    """Read a UTF-8 migration, optionally selecting a backend-specific path.

    A path mapping uses canonical backend names (MariaDB selects MySQL).
    Substitute caller-supplied trusted DDL fragments for exact ``{{name}}``
    tokens. Unspecified tokens survive, as in the source renderer.
    """
    backend = normalize_backend(backend)
    template = path[backend] if isinstance(path, Mapping) else path
    sql = template.read_text(encoding="utf-8")
    for key, value in (substitutions or {}).items():
        sql = sql.replace("{{" + key + "}}", str(value))
    return sql


# Match opaque SQL tokens first so comment markers, keywords and semicolons
# inside a literal never reach the statement splitter.
_COMMENTS = r"(?P<line>--[^\r\n]*)|(?P<block>/\*.*?(?:\*/|\Z))"
_ANSI_QUOTES = r"""(?P<quoted>'(?:''|[^'])*(?:'|\Z)|"(?:""|[^"])*(?:"|\Z))"""
_TERMINATOR = r"(?P<semi>;)"
_QUOTED_IDENTIFIER = r"(?P<identifier>`(?:``|[^`])*(?:`|\Z)|\[[^\]]*(?:\]|\Z))"
_DOLLAR_TAG = r"(?P<tag>(?<![\w$])\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$)"
_GENERIC = re.compile(
    f"{_COMMENTS}|{_ANSI_QUOTES}|{_QUOTED_IDENTIFIER}|{_TERMINATOR}", re.DOTALL
)
# In PostgreSQL an E-prefixed literal also recognizes backslash escapes, and
# /* */ comments nest. Ordinary strings still use doubled quotes.
_PG_ESCAPE_STRING = r"(?P<escape>(?<![\w$])[Ee]'(?:''|\\.|[^'\\])*(?:'|\Z))"
_PG_COMMENT_DELIMITERS = re.compile(r"/\*|\*/")
_POSTGRES = re.compile(
    rf"(?P<line>--[^\r\n]*)|(?P<block>/\*)|{_PG_ESCAPE_STRING}|"
    rf"{_ANSI_QUOTES}|{_DOLLAR_TAG}|{_TERMINATOR}",
    re.DOTALL,
)
# Unlike standard SQL, MySQL permits 4--1 as 4 minus negative 1.
_MYSQL_LINE_PREFIX = r"(?:--(?=[\x00-\x20\x7f]|\Z)|#)"
_MYSQL = re.compile(
    "|".join(
        (
            rf"(?P<line>{_MYSQL_LINE_PREFIX}[^\r\n]*)|(?P<block>/\*.*?(?:\*/|\Z))",
            r"""(?P<quoted>'(?:''|\\.|[^'\\])*(?:'|\Z)|"(?:""|\\.|[^"\\])*(?:"|\Z)|`(?:``|[^`])*(?:`|\Z))""",
            r"(?P<composite>\bEND\s+(?:IF|LOOP|CASE|WHILE|REPEAT)\b)",
            r"(?P<keyword>\b(?:BEGIN|END|CASE)\b)",
            _TERMINATOR,
        ),
    ),
    re.DOTALL | re.IGNORECASE,
)


def _tokens(sql: str, pattern: re.Pattern[str]) -> Iterator[tuple[str, str]]:
    """Yield original text spans, consuming each quoted or commented region whole."""
    start = 0
    while match := pattern.search(sql, start):
        if match.start() > start:
            yield "text", sql[start : match.start()]
        end = match.end()
        if match.lastgroup == "tag":
            tag = match.group()
            closing = sql.find(tag, end)
            end = len(sql) if closing < 0 else closing + len(tag)
        elif match.lastgroup == "block" and pattern is _POSTGRES:
            depth = 1
            for delimiter in _PG_COMMENT_DELIMITERS.finditer(sql, end):
                depth += 1 if delimiter.group() == "/*" else -1
                if not depth:
                    end = delimiter.end()
                    break
            else:
                end = len(sql)
        yield match.lastgroup, sql[match.start() : end]
        start = end
    if start < len(sql):
        yield "text", sql[start:]


def _split_semicolon_statements(sql: str, backend: str) -> list[str]:
    postgres = backend == "postgres"
    statements: list[str] = []
    buffer: list[str] = []
    executable = False
    for kind, token in _tokens(sql, _POSTGRES if postgres else _GENERIC):
        if kind == "semi":
            if (
                backend == "sqlite"
                and executable
                and not sqlite3.complete_statement("".join(buffer) + ";")
            ):
                # SQLite CREATE TRIGGER contains semicolons before the final END.
                buffer.append(token)
                continue
            if executable:
                statements.append("".join(buffer).strip())
            buffer.clear()
            executable = False
        elif kind != "line" or postgres:
            buffer.append(token)
            # Preserve the source PostgreSQL treatment of block comments.
            if kind != "line" and (kind != "block" or postgres) and token.strip():
                executable = True
    if executable:
        statements.append("".join(buffer).strip())
    return statements


def split_statements(sql: str) -> list[str]:
    """Split ordinary semicolon-delimited SQL. Drop line comments outside quotes."""
    return _split_semicolon_statements(sql, "generic")


def split_postgres_statements(sql: str) -> list[str]:
    """Keep attached comments and dollar-quoted PL/pgSQL bodies intact."""
    return _split_semicolon_statements(sql, "postgres")


def _has_executable_sql(statement: str) -> bool:
    return any(
        line.strip() and not line.lstrip().startswith("--")
        for line in statement.splitlines()
    )


def split_oracle_statements(sql: str) -> list[str]:
    """Split SQL*Plus-style files with line-terminated SQL and slash-delimited PL/SQL."""
    statements: list[str] = []
    buffer: list[str] = []
    in_plsql = False
    for raw in sql.splitlines():
        line = raw.rstrip()
        stripped = line.strip()
        upper = stripped.upper()
        if upper.startswith(("WHENEVER ", "PROMPT ", "REM ", "SET DEFINE ")):
            continue
        if upper.startswith(
            (
                "DECLARE",
                "BEGIN",
                "CREATE OR REPLACE TRIGGER",
                "CREATE OR REPLACE FUNCTION",
            )
        ):
            in_plsql = True
        if stripped == "/" and in_plsql:
            block = "\n".join(buffer).strip()
            if _has_executable_sql(block):
                statements.append(block)
            buffer.clear()
            in_plsql = False
            continue
        buffer.append(line)
        if stripped.endswith(";") and not in_plsql:
            statement = "\n".join(buffer).strip().removesuffix(";").rstrip()
            if _has_executable_sql(statement):
                statements.append(statement)
            buffer.clear()
    tail = "\n".join(buffer).strip()
    if _has_executable_sql(tail):
        statements.append(tail.removesuffix(";").rstrip())
    return statements


def split_db2_statements(sql: str) -> list[str]:
    """Recognize Db2 CLP @-terminated migrations, including compound statements."""
    lines = sql.splitlines()
    if not any(
        line.strip().startswith("--#SET TERMINATOR @") or line.rstrip().endswith("@")
        for line in lines
    ):
        return split_postgres_statements(sql)
    statements: list[str] = []
    buffer: list[str] = []
    for raw in lines:
        stripped = raw.strip()
        if stripped.startswith("--#SET TERMINATOR"):
            continue
        if stripped.endswith("@"):
            if stripped != "@":
                buffer.append(raw.rstrip()[:-1])
            statement = "\n".join(buffer).strip()
            if _has_executable_sql(statement):
                statements.append(statement)
            buffer.clear()
        else:
            buffer.append(raw)
    tail = "\n".join(buffer).strip()
    if _has_executable_sql(tail):
        statements.append(tail)
    return statements


def split_mysql_statements(sql: str) -> list[str]:
    """Split native MySQL/MariaDB migrations, retaining compound trigger bodies."""
    statements: list[str] = []
    buffer: list[str] = []
    block_depth = case_depth = 0
    ended_block = False
    possible_transaction = False
    executable = False
    for kind, token in _tokens(sql, _MYSQL):
        # A standalone BEGIN [WORK] begins a transaction. Only significant
        # tokens between BEGIN and its semicolon can open a compound body.
        if possible_transaction and kind not in ("line", "block", "semi"):
            possible_transaction = token.strip().upper() in ("", "WORK")
        if kind == "keyword":
            upper = token.upper()
            if upper == "BEGIN":
                possible_transaction = block_depth == 0
                block_depth += 1
            elif block_depth and upper == "CASE":
                case_depth += 1
            elif block_depth and upper == "END":
                if case_depth:
                    case_depth -= 1
                else:
                    block_depth -= 1
                    ended_block = block_depth == 0
        elif kind == "composite" and token.upper().endswith("CASE") and case_depth:
            case_depth -= 1
        if kind == "semi" and possible_transaction:
            block_depth = 0
            possible_transaction = False
        if kind == "semi" and not block_depth:
            if executable:
                # The outer END; is part of a stored routine's DDL.
                statements.append(
                    ("".join(buffer) + (";" if ended_block else "")).strip()
                )
            buffer.clear()
            ended_block = executable = False
        else:
            buffer.append(token)
            if kind != "line" and token.strip():
                executable = True
    if executable:
        statements.append("".join(buffer).strip())
    return statements


def strip_mysql_leading_comments(statement: str) -> str:
    """Remove a migration header for aiomysql. Preserve comments in a trigger body."""
    lines = statement.splitlines(keepends=True)
    for i, line in enumerate(lines):
        if line.strip() and not re.match(_MYSQL_LINE_PREFIX, line.lstrip()):
            return "".join(lines[i:])
    return ""


def split_migration_sql(sql: str, *, backend: str) -> list[str]:
    """Return the native statements to submit separately to the selected driver."""
    backend = normalize_backend(backend)
    if backend == "sqlite":
        return _split_semicolon_statements(sql, backend)
    if backend == "mysql":
        return [
            strip_mysql_leading_comments(stmt) for stmt in split_mysql_statements(sql)
        ]
    return {
        "postgres": split_postgres_statements,
        "oracle": split_oracle_statements,
        "db2": split_db2_statements,
    }[backend](sql)
