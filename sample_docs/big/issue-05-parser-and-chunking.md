# 05 — Parser and chunking

Type: task
Status: done
Blocked by: 01

## What

`app/worker/parser.py`:

- PDF via `pypdf`, plus MD and TXT (read as text, no HTML stripping needed).
- Recursive splitting into 512-char chunks with 64-char overlap.
- Raise a typed `ParseError` for unreadable/empty input so 04 can classify it as permanent (DLQ) rather than transient.

## Done when

Unit tests: same input twice → byte-identical chunk list; consecutive chunks overlap by exactly 64 chars; a truncated PDF raises `ParseError`; a 0-byte TXT raises `ParseError`.

## Notes

Pure functions, no DB, no broker — that's why this only needs 01. Keep it importable without a running stack so its tests stay fast.
