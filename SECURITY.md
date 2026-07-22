# Security Policy

## Supported Versions

PredictiveCache is currently pre-v1. Security fixes are applied to the latest
published release only.

## Reporting a Vulnerability

Do not open a public issue for a suspected vulnerability involving stale data,
SQL exposure, persisted metadata, argument handling, or dependency compromise.
Use GitHub's private vulnerability reporting feature for this repository.

Include:

- the affected version or commit;
- a minimal reproduction;
- the expected and observed behavior;
- the correctness or confidentiality impact;
- any known workaround.

Avoid including production SQL, credentials, argument values, result rows, or
other sensitive application data.

## Security Boundaries

- PredictiveCache is an optimization layer, not an authorization boundary.
- SQL and arguments are still executed by the configured database connection.
- Writes outside the wrapper require `InvalidateTables` or `InvalidateAll`.
- Original executable SQL is not persisted unless
  `WithPersistRawSQL(true)` is enabled.
- Argument values, result rows, sessions, and cache entries are not persisted.
- Explicit transaction caching and prefetching are outside the current scope.
