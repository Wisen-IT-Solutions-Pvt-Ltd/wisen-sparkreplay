# Security policy

Report vulnerabilities privately to info@wisenitsolutions.com with "wisen-sparkreplay
security" in the subject. Please do not open public issues for security problems. We aim to
acknowledge reports within 5 working days.

## Design rules

- Nothing read from a repository, manifest or bundle is executed or deserialized with pickle.
  Replay calls public DataFrame methods from an allowlist with structured arguments, and
  Python code only through functions registered again in the replaying process.
- Credentials are never persisted: reader options and configuration keys that look sensitive
  are removed or redacted; only allowlisted environment variables are read.
- Sensitive columns are masked in previews, samples, diff samples, reports and AI payloads.
- Replays never write outside the repository and never touch production streaming
  checkpoints.
- Imported bundles are untrusted: member names, links, sizes, compression ratios and hashes
  are checked before extraction; JSON is parsed with size and depth limits; YAML with
  `safe_load`.
- The dashboard binds to 127.0.0.1 and requires a bearer token on any other address.
- The AI assistant is off by default, needs explicit authorization, redacts its payload,
  treats evidence as untrusted data and never executes generated code.

## Known limits

Redaction is pattern based; the audit chain is tamper-evident, not tamper-proof; bundle
verification checks integrity, not authenticity; plugins are trusted code.
