# Stock-selection research core

The optional `research` extra pins TradingAgents. This library is retained for a later
comparison with a reviewed rule strategy. Production AI calls for that comparison are
forbidden. Importing the library or constructing a service does not start an analysis.

`papertrade.research.service.ResearchService(output_dir, settings=None, *, model=None)`
accepts an injected local model. Await `analyze(snapshot, inputs=None, *, trusted=None)`
for a ResearchResult, or `aclose()` to stop the service. Identical active requests share
one task. Optional inputs are news, sentiment and fundamentals. Records published after
the snapshot cutoff are counted and excluded. All nested timestamp, as_of, received_at
and published_at fields in the snapshot and eligible records require a UTC offset and
must be at or before the cutoff. Missing groups keep their availability records.

A provider status must be absent or an empty mapping. No retained producer needs one.
A future provider requires separate approval and a tested definition of its fields and times.
Credential fields in any snapshot, input (including excluded records) or status cause
refusal before reuse or model execution. The exact case-folded names, ignoring whitespace,
periods, underscores and hyphens, are authorization, authentication, headers, accesstoken,
refreshtoken, clientsecret, apikey, credentials, clientid, cookie, xapikey, proxyauthorization,
setcookie, idtoken, bearertoken, password, passwords, privatekey and privatekeys.
The check cannot identify secrets written as ordinary prose.

A completed result returns its rating, executed nodes, paths and an in-memory integrity
record with the run ID and sorted relative file names and SHA-256 hashes. The service
rechecks its own record for same-instance reuse. Across instances the caller must supply
the complete record from its sealed journal outside the bundle. No record, malformed
evidence, changed files or an occupied destination cause refusal. Choose a separate output
directory explicitly for a new analysis. Failed attempts are stored under failed/ and
never supply a rating. The inspection function `papertrade.research.reporting.read_result`
parses historical bundles without establishing trust in their text.

Before using a rating the later experiment must seal the returned record, source revision,
model settings, evidence time, report completion time and decision time. It must verify
as_of <= observed_at and report availability before the decision. File verification only
detects replacement while the independent record remains intact. Historical files_sha256
records are preserved in their original sessions.

Production CodexSettings require explicit protected_state directories. The service can
recognize its own source checkout. Installed users must also supply an absolute repository
directory that they have verified. A different explicit repository adds to the package
location protection. Include each ledger, journal, reports and external-storage root actually
used. A deny rule for a directory cannot establish protection for an independently named
external symlink target. List that target explicitly. Additional protected_paths, the output,
~/.config/secrets and ~/.aws remain protected. A path may still change after validation and
before sandbox startup. Nested sandbox startup failed under strict.sb, so OS-level denial and
runtime startup with the deny rules still require independent verification.

Graph setup and execution use a separate context with LangSmith tracing disabled. Offline
injected models are trusted code. The graph keeps its own local role progress. The baseline
delivered synthetic input to a local tracer when enabled. Historical tracing and external
transmission were not checked.
