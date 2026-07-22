// Package predictivecache wraps database/sql access with bounded exact caching
// and conservative predictive prefetching for repeated PostgreSQL query flows.
//
// The client learns transitions between normalized SQL templates online. When
// a likely next SELECT and all of its arguments can be bound confidently, the
// query may be executed in a bounded background worker and inserted into the
// same exact result cache used by foreground queries.
//
// Predictive prefetch is disabled by default. Applications should identify
// request-local flows with WithSessionID and optionally WithRoute, then enable
// and tune prefetching only after reviewing Stats and Explain output.
//
// Writes executed through Client invalidate affected table versions. If other
// database clients write to the same tables, applications must call
// Client.InvalidateTables or Client.InvalidateAll before relying on cached
// reads.
package predictivecache
