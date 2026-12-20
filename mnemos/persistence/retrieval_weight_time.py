"""Canonical spelling of retrieval-weight ledger instants."""

from __future__ import annotations


def canonical_instant(text: str) -> str:
    """Return the microsecond spelling of a validated canonical UTC instant.

    The ledger contract accepts both ``...:00+00:00`` and
    ``...:00.000000+00:00``. Text comparison orders the two spellings of one
    instant differently, so every compared or stored text instant uses this
    single form, the one the typed engines already return.
    """
    if "." in text:
        return text
    return text[:-6] + ".000000" + text[-6:]
