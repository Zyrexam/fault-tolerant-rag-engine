## Test suite

| When | Environment | Result |
|---|---|---|
| session start | no Postgres | 29 passed, 2 skipped, 5 errors |
| after FTS parity fix | no Postgres | 32 passed, 7 skipped |
| after review fixes | no Postgres | 55 passed, 7 skipped |
| after Docker + pgvector | live Postgres 16 + pgvector | **62 passed, 0 skipped** |

