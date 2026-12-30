"""Seeded, bounded fuzzing of the client's pure input handling (offline).

FUZZ_ITERATIONS / FUZZ_SEED as in _fuzzlib. Out-of-range values (negative,
2**63/2**64, NaN/inf, wrong types, NUL, lone surrogates, 100k strings, traversal)
are mixed into every target.
"""
from __future__ import annotations

import math
from datetime import datetime

import pytest

from _fuzzlib import (HUGE, ITERATIONS, NUMBERS, STRINGS, WRONG_TYPES, hostile_string,
                      rand_text, rng, where)
from fileengine import ManagedFiles, fileservice_pb2
from fileengine import exceptions as fx
from fileengine.client import (_PERM_LETTERS, _classify_server_error, _coerce_effect,
                               _coerce_permission, _safe_dt, _validate_range)
from fileengine.directory import (CORE_ONLY_ROLES, effective_roles, group_for_role,
                                  is_person_dn, is_reserved_role)


def _client(stub):
    mf = object.__new__(ManagedFiles)
    mf.stub = stub
    mf.user, mf.tenant, mf.roles, mf.claims, mf.source_addr = "u@x", "acme", ["users"], [], ""
    return mf


class _UploadStub:
    def __init__(self):
        self.messages = []

    def StreamFileUpload(self, requests):
        self.messages = list(requests)
        return fileservice_pb2.PutFileResponse(success=True)


def test_fuzz_put_stream_messages_are_bounded_and_reassemble():
    r = rng("put_stream")
    for i in range(ITERATIONS):
        chunks = []
        for _ in range(r.randint(0, 6)):
            kind = r.random()
            if kind < 0.1:
                chunks.append(None)
            elif kind < 0.2:
                chunks.append(b"")
            elif kind < 0.35:
                chunks.append(rand_text(r, 50).encode("utf-8", "surrogatepass").decode(
                    "utf-8", "replace"))                   # a str chunk
            else:
                chunks.append(bytes(r.getrandbits(8) for _ in range(r.choice([1, 7, 64, 3000]))))
        size = r.choice([1, 2, 3, 7, 64, 4096, 0, -1, -(2**63), 2**63])
        stub = _UploadStub()
        _client(stub).put_stream("f1", list(chunks), chunk_size=size)
        limit = max(1, size)
        expected = b"".join(c.encode() if isinstance(c, str) else c for c in chunks if c)
        ctx = where(i, "put_stream", (chunks, size))
        assert stub.messages, ctx
        assert all(len(m.data) <= limit for m in stub.messages), ctx
        assert b"".join(m.data for m in stub.messages) == expected, ctx
        assert stub.messages[0].uid == "f1", ctx
        assert all(m.uid == "" for m in stub.messages[1:]), ctx
        assert all(m.data for m in stub.messages[1:]), ctx          # no empty trailing frames


class _NoRpc:
    def __init__(self):
        self.calls = 0

    def StreamFileDownload(self, request):
        self.calls += 1
        return iter([fileservice_pb2.GetFileResponse(success=True, data=b"x")])


def test_fuzz_range_validation_refuses_out_of_range_before_any_rpc():
    r = rng("range")
    ints = [0, 1, 5, 2**62, 2**63 - 1, 2**63, 2**64, -1, -2, -(2**63), -(2**64)]
    for i in range(ITERATIONS):
        off = r.choice(ints + [r.randint(-10**6, 10**6)])
        ln = r.choice(ints + [r.randint(-10**6, 10**6)])
        stub = _NoRpc()
        ctx = where(i, "range", (off, ln))
        method = r.choice(["get", "get_range", "get_stream", "get_range_stream"])
        call = getattr(_client(stub), method)
        if off < 0 or ln < 0 or off > 2**63 - 1 or ln > 2**63 - 1:
            with pytest.raises(fx.InvalidRequestError):
                out = call("f1", offset=off, length=ln)
                if method.endswith("stream"):
                    list(out)                         # generators validate on first next()
            assert stub.calls == 0, ctx
        else:
            out = call("f1", offset=off, length=ln)
            if method.endswith("stream"):
                list(out)
            assert stub.calls == 1, ctx
    # wrong types never reach the wire either (typed error or TypeError)
    for bad in [None, "5", 1.5, float("nan"), float("inf"), [], {}]:
        stub = _NoRpc()
        with pytest.raises((TypeError, fx.InvalidRequestError)):
            _client(stub).get("f1", offset=bad)
        assert stub.calls == 0, bad
    assert _validate_range(True, False, "x") is None      # bool is an int: 1, 0


def test_fuzz_server_error_classification_is_total_and_ordered():
    r = rng("classify")
    keywords = ["read-only", "readonly", "unavailable", "permission", "not authorized",
                "forbidden", "access denied", "not found", "does not exist", "no such",
                "already exists", "invalid", "malformed", "no file data"]
    allowed = {None, fx.WriteUnavailableError, fx.ServiceUnavailableError,
               fx.PermissionDeniedError, fx.NotFoundError, fx.AlreadyExistsError,
               fx.InvalidRequestError}
    for i in range(ITERATIONS):
        parts = [hostile_string(r) for _ in range(r.randint(0, 2))]
        if r.random() < 0.6:
            parts.insert(r.randint(0, len(parts)), r.choice(keywords).upper()
                         if r.random() < 0.3 else r.choice(keywords))
        msg = " ".join(parts) if r.random() > 0.05 else r.choice([None, ""])
        got = _classify_server_error(msg)
        ctx = where(i, "classify", msg)
        assert got in allowed, ctx
        low = (msg or "").lower()
        # a read-only failover must always surface as the transient write error
        if "read-only" in low or "readonly" in low:
            assert got is fx.WriteUnavailableError, ctx
        if got is None:
            assert not any(k in low for k in keywords), ctx


def test_fuzz_check_raises_a_typed_error_for_every_failure():
    from fileengine.client import _check
    r = rng("check")
    for i in range(ITERATIONS):
        msg = r.choice([hostile_string(r), None, "", "x" * 100_000])
        if msg and any(0xD800 <= ord(c) <= 0xDFFF for c in msg):
            msg = msg.encode("utf-8", "replace").decode()   # a proto string cannot hold one
        resp = fileservice_pb2.PutFileResponse(success=False, error=msg or "")
        with pytest.raises(fx.FileEngineError) as caught:
            _check(resp, "op", "u1")
        assert caught.value.operation == "op" and caught.value.uid == "u1", where(i, "check", msg)
        assert _check(fileservice_pb2.PutFileResponse(success=True), "op") is not None


def test_fuzz_safe_dt_never_raises_and_returns_a_datetime_or_none():
    r = rng("safe_dt")
    for i in range(ITERATIONS):
        v = r.choice([*NUMBERS, *HUGE, r.randint(-2**70, 2**70), r.random() * 1e20, 1796000000,
                      1796000000123, 1796000000123456, 1796000000123456789])
        out = _safe_dt(v)
        ctx = where(i, "safe_dt", v)
        assert out is None or isinstance(out, datetime), ctx
        if isinstance(v, float) and math.isnan(v):
            assert out is None, ctx
    # each unit of the same instant lands on the same second
    s = _safe_dt(1796000000)
    for scaled in (1796000000_000, 1796000000_000_000, 1796000000_000_000_000):
        out = _safe_dt(scaled)
        assert out is not None and abs((out - s).total_seconds()) < 1, scaled


def test_fuzz_permission_coercion():
    r = rng("permission")
    names = list(fileservice_pb2.Permission.keys())
    for i in range(ITERATIONS):
        kind = r.random()
        if kind < 0.4:
            letter = r.choice(list(_PERM_LETTERS))
            letter = letter.upper() if r.random() < 0.5 else letter
            pad = r.choice(["", " ", "\t"])
            assert _coerce_permission(pad + letter + pad) == \
                fileservice_pb2.Permission.Value(_PERM_LETTERS[letter.lower()]), where(i, "perm", letter)
        elif kind < 0.7:
            n = r.choice(names)
            assert _coerce_permission(n.lower()) == fileservice_pb2.Permission.Value(n)
        else:
            v = r.choice([*STRINGS, *WRONG_TYPES, "q", "rw", "READ_ALL"])
            try:
                out = _coerce_permission(v)
            except (ValueError, TypeError, AttributeError):
                continue
            # accepted: must be a real enum value, or an int the caller passed through
            assert isinstance(out, int), where(i, "perm", v)
            if isinstance(v, str):
                assert out in fileservice_pb2.Permission.values(), where(i, "perm", v)


def test_fuzz_effect_coercion_deny_spellings():
    r = rng("effect")
    for i in range(ITERATIONS):
        spelled = "".join(c.upper() if r.random() < 0.5 else c for c in "deny")
        pad = r.choice(["", " ", "\t", "\n "])
        assert _coerce_effect(pad + spelled + pad) == fileservice_pb2.DENY, where(i, "effect", spelled)
        assert _coerce_effect(r.choice(["allow", "ALLOW", " Allow "])) == fileservice_pb2.ALLOW


def test_fuzz_effect_coercion_refuses_every_other_string():
    r = rng("effect_unknown")
    for i in range(ITERATIONS):
        s = hostile_string(r) if r.random() < 0.5 else rand_text(r)
        if s.strip().lower() in ("allow", "deny"):
            continue
        with pytest.raises(fx.InvalidRequestError):
            _coerce_effect(s)
            raise AssertionError(where(i, "effect_unknown", s))


def test_fuzz_auth_context_never_raises_on_odd_claims():
    r = rng("auth_ctx")
    for i in range(ITERATIONS):
        claims = [r.choice([hostile_string(r), ("k", "v"), ["a", "b"], {"x": "y"}, ("1", "2", "3"),
                            None, 7, ("only",)]) for _ in range(r.randint(0, 5))]
        mf = _client(None)
        ctx = where(i, "auth_ctx", claims)
        try:
            auth = mf._create_auth_context(claims=claims, tenant=r.choice(["", "acme", None]))
        except (TypeError, ValueError) as e:
            # protobuf refuses a non-str claim value and a lone surrogate (which
            # cannot be UTF-8); anything else raising here is a client bug.
            surrogate = any(isinstance(c, str) and any(0xD800 <= ord(ch) <= 0xDFFF for ch in c)
                            for c in claims)
            assert surrogate or any(isinstance(c, (dict, tuple, list)) for c in claims), (ctx, e)
            continue
        for c in claims:
            if isinstance(c, str):
                assert auth.claims[c] == c, ctx
        assert auth.tenant == (auth.tenant or ""), ctx


def test_fuzz_directory_rules():
    r = rng("directory")
    reserved = ["system_admin", " SYSTEM_x ", "Tenant_Admin", "erasure_admin",
                "accountability_reader", "system_"]
    for i in range(ITERATIONS):
        groups = [r.choice([*reserved, *STRINGS[:20], "users", "administrators", "erasure_admins",
                            "ADMINISTRATORS", None, rand_text(r, 10)]) for _ in range(r.randint(0, 8))]
        out = effective_roles(groups)
        ctx = where(i, "effective_roles", groups)
        assert out == sorted(set(out)), ctx
        assert not any(is_reserved_role(x) for x in out if x not in ("tenant_admin", "erasure_admin")), ctx
        if "tenant_admin" in out:
            assert any(g and " ".join(str(g).split()).lower() == "administrators" for g in groups), ctx
        role = r.choice([*reserved, *STRINGS, *WRONG_TYPES[:4], "tenant_admin", "users"])
        g = group_for_role(role)
        assert g == "" or not is_reserved_role(g), where(i, "group_for_role", role)
        n = " ".join(str(role or "").split()).lower()
        assert is_reserved_role(role) is (bool(n) and (n.startswith("system_") or n in CORE_ONLY_ROLES))


def test_fuzz_person_dn_is_strictly_under_the_base():
    r = rng("person_dn")
    base, bind = "ou=users,dc=x", "cn=admin,dc=x"
    for i in range(ITERATIONS):
        dn = r.choice([
            f"uid={rand_text(r, 8)},{base}", f"uid=a,{base.upper()}", base, f",{base}",
            f"uid=a,ou=xusers,dc=x", f"uid=a,{base},dc=evil", f"uid=a,ou=users,dc=x\x00",
            bind, bind.upper(), "", None, f"uid=../..,{base}", "x" * 100_000 + "," + base,
            f"uid=a,ou=services,dc=x", hostile_string(r),
        ])
        got = is_person_dn(dn, base, bind)
        d = (dn or "").strip().lower()
        ctx = where(i, "person_dn", dn)
        assert got is (bool(d) and d != bind and d.endswith("," + base)), ctx
        if got:
            assert d != base, ctx
    assert is_person_dn("uid=a," + base, "", bind) is False          # no base: nobody
