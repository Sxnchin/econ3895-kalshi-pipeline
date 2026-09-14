"""Collectors: API in, immutable raw out (§0.1).

Nothing in this package parses, reshapes, or interprets a payload. Each module
fetches, wraps the response in rawio's envelope, and writes it verbatim. All
meaning is assigned later, in normalize/, so that a bug in interpretation is
always fixable by a rebuild rather than by a re-collection that is no longer
possible (docs/VERIFIED_API.md, "Archived markets are GONE").
"""
