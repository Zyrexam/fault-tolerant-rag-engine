## Review findings rejected after verification

- Remove `fail_at_step` from production code: spec §5.3 explicitly requires fault injection.
- Restore deleted invariant comments: the owner explicitly asked for all comments removed.
- Claim/lock the run to stop concurrent resumes: real, but needs a lease column; out of scope.
- Merge the two RRF implementations / collapse the step dispatch switches: shared part is a
  two-line formula; the closure-table version is less readable.
- Drop the `resume()` wrapper: it is the spec API.

