# The tenant's own storage (F4) and the retired TriggerSync (F3), against a fake
# stub: what goes on the wire and what the caller gets back.
import unittest

from fileengine import ManagedFiles, TenantStorage
from fileengine import fileservice_pb2


class _FakeStub:
    def __init__(self, reply):
        self.reply = reply
        self.requests = []

    def GetTenantStorage(self, request):
        self.requests.append(request)
        return self.reply


def _client(stub):
    mf = object.__new__(ManagedFiles)
    mf.stub = stub
    mf.user = "admin@rationalboxes.com"
    mf.tenant = "acme"
    mf.roles = ["tenant_admin"]
    mf.claims = []
    mf.source_addr = ""
    return mf


def _reply(**kw):
    r = fileservice_pb2.TenantStorageResponse(success=True, measured_at=1796000000)
    r.active.bytes, r.active.files, r.active.versions = 150, 2, 3
    r.deleted.bytes, r.deleted.files, r.deleted.versions = 20, 1, 1
    r.renditions.bytes, r.renditions.files, r.renditions.versions = 9, 4, 4
    for k, v in kw.items():
        setattr(r, k, v)
    return r


class TenantStorageTests(unittest.TestCase):
    def test_asks_for_the_callers_own_tenant(self):
        stub = _FakeStub(_reply())
        _client(stub).get_tenant_storage()
        rq = stub.requests[0]
        self.assertEqual(rq.tenant, "acme")
        self.assertEqual(rq.auth.tenant, "acme")
        self.assertEqual(rq.auth.user, "admin@rationalboxes.com")

    def test_returns_the_three_classes(self):
        got = _client(_FakeStub(_reply())).get_tenant_storage()
        self.assertIsInstance(got, TenantStorage)
        self.assertEqual((got.active.bytes, got.active.files, got.active.versions), (150, 2, 3))
        self.assertEqual(got.deleted.bytes, 20)
        self.assertEqual(got.renditions.files, 4)
        self.assertEqual(got.measured_at, 1796000000)

    def test_a_failed_reply_raises(self):
        bad = fileservice_pb2.TenantStorageResponse(success=False, error="database unavailable")
        with self.assertRaises(Exception):
            _client(_FakeStub(bad)).get_tenant_storage()

    def test_trigger_sync_is_gone(self):
        # Retired (F3): the server never did anything with it.
        self.assertFalse(hasattr(ManagedFiles, "trigger_sync"))


if __name__ == "__main__":
    unittest.main()
