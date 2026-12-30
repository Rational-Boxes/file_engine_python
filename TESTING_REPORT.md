# Testing report: test/hardening-mutation-fuzz (2026-12-30)

Scope: a review of the test suite for short-circuits, a curated mutation harness,
seeded fuzz tests. No product source was changed. Everything was run with the
local dev services stopped.

## How to run

    python3 -m pytest tests -q
    python3 tests/mutation/run_mutations.py            # all mutants (--list, ids, --against a,b)
    FUZZ_ITERATIONS=2000 FUZZ_SEED=7 python3 -m pytest tests/fuzz -q

The fuzz defaults are 200 iterations and seed 20261230, and each failure names
`FUZZ_SEED`, the target and the iteration. Mutant runs use 60 iterations. The
harness refuses to run on a dirty target and always restores the original bytes.

## Counts

| | passed | skipped | xfailed (strict) |
|---|---|---|---|
| baseline | 44 | 40 | 0 |
| after | 72 | 40 | 9 |

The 40 skips are live, and they were **not run**. test_integration_full,
test_streaming and test_e2e_performance skip with "core :50051 not reachable",
which is true because the core is stopped. The live part of test_directory_roles
skips with "dev directory not reachable", which is also true: nothing listens on
:1389. The only OpenLDAP container running belongs to another project on :2389.

## Short-circuits found and fixed

| file:line (before) | problem | fix |
|---|---|---|
| tests/test_integration_full.py test_60 | a bare `try: ...; except: pass` around the call that must fail, so the test passed whether or not it raised | `assertRaises` context on the expected typed error |
| tests/test_integration_full.py test_40 | granted to a fixed principal `dave` and checked only the after state. A leftover grant from an earlier run, or read-by-default, made it pass without the grant doing anything | a unique principal `dave_<suffix>`, plus a pre-grant denial check for w/d/m (EXECUTE is excluded because its default is unverified) |
| tests/test_streaming.py test_upload_exceeds... | computed the sha256 of the uploaded body and never compared it with anything | streams the content back and compares digests |
| tests/test_e2e_performance.py test_02 | the skip check came after the grant (side effects, then a skip), the skip reason did not name what was missing, and the after value could be None | the skip check comes first and names the podman container (FILEENGINE_PG_CONTAINER, default audit-test-pg); asserts the after value is not None |

## Mutation testing

20 mutants on client.py and directory.py.
**Original suite: 5 killed, 15 survived. Hardened suite: 20 killed, 0 survived.**

| id | file | mutation | original suite | hardened suite | killed by |
|---|---|---|---|---|---|
| P01 | `client.py` | negative offset accepted (< becomes <=-2) | killed | killed | `test_range_reads.py::RangeValidation` |
| P02 | `client.py` | negative length check dropped | killed | killed | `test_range_reads.py::RangeValidation` |
| P03 | `client.py` | put_stream no longer re-splits oversized chunks | survived | killed | `test_offline_hardening.py::PutStreamWire` |
| P04 | `client.py` | every upload message carries uid+auth | survived | killed | `test_offline_hardening.py::PutStreamWire::test_only_the_first_message_names_the_target` |
| P05 | `client.py` | empty body sends nothing | survived | killed | `test_offline_hardening.py::PutStreamWire::test_an_empty_body_still_sends_the_target` |
| P06 | `client.py` | chunk_size clamp removed (0 -> range() step error) | survived | killed | `test_fuzz_client.py::test_fuzz_put_stream_messages_are_bounded_and_reassemble` |
| P07 | `client.py` | range metadata read from every frame, not the first | killed | killed | `test_range_reads.py::RangeMetadata` |
| P08 | `client.py` | read-only failover classified as plain unavailable | survived | killed | `test_fuzz_client.py::test_fuzz_server_error_classification_is_total_and_ordered` |
| P09 | `client.py` | unknown server errors no longer fall back to default_cls | survived | killed | `test_offline_hardening.py::test_an_unrecognised_read_error_is_not_found_not_a_generic_failure` |
| P10 | `client.py` | permission letters no longer case-insensitive | survived | killed | `test_fuzz_client.py::test_fuzz_permission_coercion` |
| P11 | `client.py` | 'deny' effect no longer trimmed / case-folded | survived | killed | `test_fuzz_client.py::test_fuzz_effect_coercion_deny_spellings` |
| P12 | `client.py` | _safe_dt only tries seconds | survived | killed | `test_fuzz_client.py::test_fuzz_safe_dt_never_raises_and_returns_a_datetime_or_none` |
| P13 | `directory.py` | reserved role prefix check dropped | killed | killed | `test_directory_roles.py::RulesTest` |
| P14 | `directory.py` | administrators -> tenant_admin derivation dropped | killed | killed | `test_directory_roles.py::RulesTest` |
| P15 | `directory.py` | person DN check accepts the bind placeholder | survived | killed | `test_offline_hardening.py::test_a_bind_dn_under_the_user_base_is_still_not_a_person` |
| P16 | `directory.py` | member limit no longer clamped to >= 1 | survived | killed | `test_offline_hardening.py::test_limit_is_clamped` |
| P17 | `directory.py` | member limit upper clamp dropped | survived | killed | `test_offline_hardening.py::test_the_member_limit_is_capped_at_1000` |
| P18 | `directory.py` | truncation flag never set | survived | killed | `test_offline_hardening.py::test_limit_cuts_and_says_so` |
| P19 | `directory.py` | sign-in name not escaped into the user filter | survived | killed | `test_offline_hardening.py::test_roles_for_user_are_effective_and_scoped` |
| P20 | `directory.py` | all_roles includes reserved names | survived | killed | `test_offline_hardening.py::test_all_roles_leave_out_reserved` |

Tests added: `tests/test_offline_hardening.py` (18 pass + 9 strict xfail). It covers
put_stream wire framing (bounded messages, only the first names the target, an
empty body still sends the target, str bodies are UTF-8, chunk_size 0 is clamped,
a failed reply raises WriteUnavailableError) and Directory against a fake ldap3:
people only, the limit cuts the list, limit clamping (0, -7, 10**9, 6, 4), the
1000 cap, a bind DN under the user base is not a person, an unrecognised read
error becomes NotFoundError, reserved and derived roles, roles_for_user escaping,
and all_roles.

## Fuzz targets (tests/fuzz/test_fuzz_client.py, helpers tests/fuzz/_fuzzlib.py)

| target | property |
|---|---|
| put_stream | every message is at most chunk_size, the payload reassembles byte-exact, and only the first message carries the target |
| _validate_range | out-of-range offset/length (negative, NaN, Inf, floats, wrong types) is refused before any RPC |
| _classify_server_error | always returns one of the known classes or None; anything mentioning read-only is WriteUnavailableError; None only when no keyword is present |
| _check | every failed reply (hostile, empty or 100k error text) raises a FileEngineError carrying the operation and uid |
| _safe_dt | never raises and returns a datetime or None for the out-of-range number set (huge, negative, NaN); s/ms/us/ns of one instant land on the same second |
| _coerce_permission | letters (any case, padded) and enum names map to the right enum value; any other input is refused or yields a real enum value |
| _coerce_effect | every case/whitespace spelling of "deny" is DENY and "allow" is ALLOW (the unknown-string bug is pinned separately) |
| _create_auth_context | odd claims never raise, except the legitimate ValueError/TypeError for surrogates and non-str values; str claims are carried verbatim |
| effective_roles / group_for_role / is_reserved_role | sorted and unique; no reserved role leaks except the derived ones; tenant_admin only from administrators; group_for_role never names a reserved group |
| is_person_dn | true exactly when strictly under the people base and not the bind DN (look-alike ou, suffix tricks, NUL, 100k); no base means nobody |

Checked at 400 iterations on seeds 20261230 and 1 to 5.

## Product bugs (pinned with strict xfail, not fixed)

- **A typo in the effect grants ALLOW** (medium). `_coerce_effect` maps every string other than "deny" to ALLOW, so `effect="denied"` or `"dney"` grants access instead of refusing it. Pinned: `test_offline_hardening.py::test_an_unknown_effect_string_is_refused_not_turned_into_allow` (several params).
- **A range beyond int64 escapes as a raw protobuf ValueError** (low). An offset of 2**63 or a length of 2**64 raises protobuf's ValueError instead of InvalidRequestError. Pinned: `test_a_range_beyond_int64_is_an_invalid_request`.
- **users_for_role reports truncated=True when only dangling members remain** (low). Pinned: `test_exactly_limit_people_plus_a_dangling_member_is_not_truncated`.

## Gaps

- The live gRPC suites and the live directory test need core :50051 and OpenLDAP :1389. Neither was running, so they were not run. They were reviewed by reading only.

## Resolved (fix/hardening-findings, 2026-12-30)

| bug | fix |
|---|---|
| unknown effect string grants ALLOW (P0) | `fileengine/client.py` `_coerce_effect`: only "allow"/"deny" (trimmed, case-insensitive) are accepted; anything else raises `InvalidRequestError` |
| range beyond int64 escapes as protobuf ValueError | `fileengine/client.py` `_validate_range`: offset/length above 2**63-1 raise `InvalidRequestError` before any RPC |
| users_for_role truncated=True with only dangling members left | `fileengine/directory.py` `users_for_role`: truncated is set only when a further member resolves to a real, new uid past the limit |

The three strict xfails are now normal tests. New fuzz target
`test_fuzz_effect_coercion_refuses_every_other_string`; the range fuzz now also
draws 2**63-1, 2**63 and 2**64. New mutants P21-P24 (P11 and P18 re-anchored to
the new code): **24 killed, 0 survived**.

Counts after: 89 passed, 33 skipped, 0 xfailed (`python3 -m pytest tests -q`);
fuzz 11 passed at FUZZ_ITERATIONS=1000 on seeds 1 and 99.

Behaviour change for callers: `grant_permission`/`revoke_permission` with an
effect string other than allow/deny now raise instead of silently granting
ALLOW. No deploy-config impact.

### Integration run (dev infra up, 2026-12-30)

- Live directory (OpenLDAP :1389): `tests/test_directory_roles.py` 14 passed
  (read-only; compares with ldapsearch, creates nothing).
- The 33 skips are the gRPC suites (test_integration_full, test_streaming,
  test_e2e_performance): the FileEngine core :50051 is deliberately stopped.
  Not run.
