# ADR-006: Verdicts never pass on missing evidence

**Decision.** Missing artifacts are `not_executed`; targets reused from history are
`not_executed`; any comparison that could not run is `inconclusive`. A verdict passes only when
data checks passed and nothing required is open. Every verdict lists its scope.
