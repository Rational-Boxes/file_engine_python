"""Offline tests that close gaps the live-only suites left open.

* put_stream's bounded-message requirement was asserted only by a LIVE test that
  checked the bytes round-tripped (tests/test_streaming.py) — which a client
  sending one 10 MiB message passes just as well. Here the wire is inspected.
* Directory.users_for_role's limit clamp / truncation / person filter were
  live-only (needs the dev directory on :1389); here a fake ldap3 connection.
* Two product gaps are pinned as strict expected failures.
"""
import unittest

import pytest

from fileengine import ManagedFiles, fileservice_pb2
from fileengine.client import MAX_WIRE_CHUNK, _coerce_effect
from fileengine.directory import Directory
from fileengine.exceptions import InvalidRequestError


class _UploadStub:
    def __init__(self):
        self.messages = []

    def StreamFileUpload(self, requests):
        self.messages = list(requests)           # drain like the server would
        return fileservice_pb2.PutFileResponse(success=True)


def _client(stub):
    mf = object.__new__(ManagedFiles)
    mf.stub = stub
    mf.user, mf.tenant, mf.roles, mf.claims, mf.source_addr = "u@x", "acme", ["users"], [], ""
    return mf


class PutStreamWire(unittest.TestCase):
    def test_one_oversized_buffer_becomes_bounded_messages(self):
        stub = _UploadStub()
        payload = bytes(range(256)) * (40 * 1024)          # 10 MiB in ONE chunk
        _client(stub).put_stream("f1", [payload])
        sizes = [len(m.data) for m in stub.messages]
        self.assertGreater(len(sizes), 1)
        self.assertTrue(all(s <= MAX_WIRE_CHUNK for s in sizes), sizes)
        self.assertEqual(b"".join(m.data for m in stub.messages), payload)

    def test_only_the_first_message_names_the_target(self):
        stub = _UploadStub()
        _client(stub).put_stream("f1", [b"a" * 10, b"b" * 10], chunk_size=4)
        self.assertEqual(stub.messages[0].uid, "f1")
        self.assertEqual(stub.messages[0].auth.tenant, "acme")
        self.assertTrue(all(m.uid == "" and not m.HasField("auth") for m in stub.messages[1:]))
        self.assertEqual([len(m.data) for m in stub.messages], [4, 4, 2, 4, 4, 2])

    def test_an_empty_body_still_sends_the_target(self):
        stub = _UploadStub()
        _client(stub).put_stream("f1", [b"", None])
        self.assertEqual(len(stub.messages), 1)
        self.assertEqual((stub.messages[0].uid, stub.messages[0].data), ("f1", b""))

    def test_str_chunks_are_utf8_and_a_nonpositive_chunk_size_is_clamped(self):
        stub = _UploadStub()
        _client(stub).put_stream("f1", ["hé"], chunk_size=0)
        self.assertEqual([m.data for m in stub.messages], [b"h", b"\xc3", b"\xa9"])

    def test_a_failed_reply_raises(self):
        class Bad(_UploadStub):
            def StreamFileUpload(self, requests):
                list(requests)
                return fileservice_pb2.PutFileResponse(success=False, error="database is read-only")
        from fileengine import WriteUnavailableError
        with self.assertRaises(WriteUnavailableError):
            _client(Bad()).put_stream("f1", [b"x"])


# ── Directory against a fake ldap3 connection ───────────────────────────────

class _Attr:
    def __init__(self, v):
        self.value = v
        self.values = v if isinstance(v, list) else [v]


class _Entry:
    def __init__(self, dn, **attrs):
        self.entry_dn = dn
        self._a = {k: _Attr(v) for k, v in attrs.items()}

    def __contains__(self, k):
        return k in self._a

    def __getattr__(self, k):
        try:
            return self.__dict__["_a"][k]
        except KeyError:
            raise AttributeError(k)


UB = "ou=users,dc=x"


class _FakeConn:
    """tenant acme: users = 5 people + the bind placeholder + a service + a dangling DN."""
    GROUPS = {
        "users": [f"uid=p{i},{UB}" for i in range(5)] + ["cn=admin,dc=x",
                                                         "uid=svc,ou=services,dc=x",
                                                         f"uid=gone,{UB}"],
        "administrators": [f"uid=p0,{UB}"],
        "system_admin": [f"uid=p1,{UB}"],
        "big": [f"uid=b{i:04d},{UB}" for i in range(1005)],
    }
    searches = []

    def __init__(self, *a, **k):
        self.entries = []

    def search(self, base, flt, search_scope=None, attributes=None, size_limit=0):
        _FakeConn.searches.append((base, flt))
        self.entries = []
        if base.startswith("ou=acme,"):
            if "(cn=" in flt:
                cn = flt.split("(cn=")[1].split(")")[0]
                if cn in self.GROUPS:
                    self.entries = [_Entry(f"cn={cn},{base}", member=self.GROUPS[cn], cn=cn)]
            elif "(member=" in flt:
                dn = flt.split("(member=")[1].rsplit("))", 1)[0]
                self.entries = [_Entry(f"cn={c},{base}", cn=c) for c, m in self.GROUPS.items()
                                if dn in m]
            else:
                self.entries = [_Entry(f"cn={c},{base}", cn=c) for c in self.GROUPS]
        elif base.endswith(UB) and base.startswith("uid=") and "gone" not in base:
            self.entries = [_Entry(base, uid=base[4:].split(",")[0])]
        elif base == UB:
            uid = flt.split("(uid=")[1].split(")")[0]
            if uid.startswith("p") and uid[1:].isdigit():
                self.entries = [_Entry(f"uid={uid},{UB}", uid=uid)]
        return True

    def unbind(self):
        pass


@pytest.fixture
def directory(monkeypatch):
    import ldap3
    monkeypatch.setattr(ldap3, "Connection", _FakeConn)
    monkeypatch.setattr(ldap3, "Server", lambda *a, **k: object())
    _FakeConn.searches = []
    return Directory("ldap://fake", "cn=admin,dc=x", "pw", user_base=UB, tenant_base="ou=t,dc=x")


def test_members_are_people_only_sorted(directory):
    assert directory.users_for_role("users", "acme") == ([f"p{i}" for i in range(5)], False)


def test_limit_cuts_and_says_so(directory):
    got, truncated = directory.users_for_role("users", "acme", limit=2)
    assert len(got) == 2 and truncated is True


@pytest.mark.parametrize("limit,expect_len,expect_trunc", [
    (0, 5, False),          # 0 means the default (500)
    (-7, 1, True),          # clamped up to 1
    (10**9, 5, False),      # clamped down to 1000
    (6, 5, False),          # more room than members: not truncated
    (4, 4, True),
])
def test_limit_is_clamped(directory, limit, expect_len, expect_trunc):
    got, truncated = directory.users_for_role("users", "acme", limit=limit)
    assert (len(got), truncated) == (expect_len, expect_trunc)


@pytest.mark.xfail(strict=True, reason=(
    "PRODUCT GAP (low): users_for_role sets truncated=True as soon as `limit` uids "
    "are collected and ANY member DN remains, even when every remaining DN is a "
    "dangling member (deleted user) that would have been skipped — so a group of "
    "exactly `limit` people plus one stale member reports 'cut short'."))
def test_exactly_limit_people_plus_a_dangling_member_is_not_truncated(directory):
    assert directory.users_for_role("users", "acme", limit=5) == ([f"p{i}" for i in range(5)], False)


def test_the_member_limit_is_capped_at_1000(directory):
    got, truncated = directory.users_for_role("big", "acme", limit=10**9)
    assert len(got) == 1000 and truncated is True


def test_a_bind_dn_under_the_user_base_is_still_not_a_person():
    from fileengine.directory import is_person_dn
    svc = f"uid=svc,{UB}"
    assert is_person_dn(svc, UB, svc) is False
    assert is_person_dn(svc.upper(), UB, " " + svc + " ") is False
    assert is_person_dn(svc, UB, "cn=other") is True


def test_an_unrecognised_read_error_is_not_found_not_a_generic_failure():
    """get/stat-style reads pass default_cls=NotFoundError for an error string
    no pattern matches; dropping it would turn 'gone' into OperationError."""
    from fileengine.exceptions import NotFoundError

    class _Stub:
        def StreamFileDownload(self, request):
            return iter([fileservice_pb2.GetFileResponse(success=False, error="E4711")])

    with pytest.raises(NotFoundError):
        _client(_Stub()).get("f1")
    with pytest.raises(NotFoundError):
        _client(_Stub()).get_range("f1")


def test_reserved_and_derived_roles(directory):
    assert directory.users_for_role("system_admin", "acme") == ([], False)
    assert directory.users_for_role("tenant_admin", "acme") == (["p0"], False)
    assert not _FakeConn.searches or all("system_admin" not in f for _, f in _FakeConn.searches)


def test_roles_for_user_are_effective_and_scoped(directory):
    assert directory.roles_for_user("p0", "acme") == ["administrators", "tenant_admin", "users"]
    assert directory.roles_for_user("p1", "acme") == ["users"]       # system_admin group confers nothing
    assert directory.roles_for_user("", "acme") == []
    assert directory.roles_for_user("p0", "other") == []
    # the sign-in name is escaped into the filter
    directory.roles_for_user("p*)(uid=*", "acme")
    assert any("p\\2a\\29\\28uid=\\2a" in f for _, f in _FakeConn.searches)


def test_all_roles_leave_out_reserved(directory):
    assert directory.all_roles("acme") == ["administrators", "big", "users"]


# ── pinned product gaps ─────────────────────────────────────────────────────

@pytest.mark.xfail(strict=True, reason=(
    "PRODUCT GAP: _coerce_effect maps EVERY string other than 'deny' to ALLOW, so a "
    "typo in grant_permission(effect=...) — 'denied', 'dney', 'DENY!' — silently "
    "grants an ALLOW, the opposite of what the caller asked for. An unknown effect "
    "should raise."))
@pytest.mark.parametrize("effect", ["denied", "dney", "DENY!", "", "block", "no"])
def test_an_unknown_effect_string_is_refused_not_turned_into_allow(effect):
    with pytest.raises((ValueError, InvalidRequestError)):
        _coerce_effect(effect)


@pytest.mark.xfail(strict=True, reason=(
    "PRODUCT GAP: _validate_range promises bad input is refused with "
    "InvalidRequestError before any RPC; an offset/length beyond int64 instead "
    "escapes as protobuf's raw ValueError('Value out of range')."))
@pytest.mark.parametrize("kw", [{"offset": 2**63}, {"length": 2**64}])
def test_a_range_beyond_int64_is_an_invalid_request(kw):
    class _Stub:
        def StreamFileDownload(self, request):
            raise AssertionError("no RPC should be sent")
    with pytest.raises(InvalidRequestError):
        _client(_Stub()).get("f1", **kw)
