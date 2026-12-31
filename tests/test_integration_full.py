"""
Full integration test for the FileEngine Python client against a RUNNING
server (default localhost:50051). Mirrors the C++ cli_full_integration suite:
filesystem ops, the copy/move-into-own-subtree guard, root-UUID aliasing,
versioning, metadata (incl. versioned), ACL (r/w/x/d/m + ALLOW/DENY + role
principals), role management, and diagnostics.

Administration is role-based: the admin client authenticates with the
``system_admin`` role (not a hardcoded root user).

Skips itself automatically if no server is reachable.
"""
import os
import time
import unittest

from fileengine import ManagedFiles, FileType, ZERO_UID, FileEngineError, NotFoundError

SERVER = os.environ.get("FILEENGINE_SERVER", "localhost:50051")


def _server_up() -> bool:
    try:
        mf = ManagedFiles(user_name="probe", user_roles=["system_admin"], server_address=SERVER)
        ok = mf.get_storage_usage() is not None
        mf.close()
        return ok
    except Exception:
        return False


@unittest.skipUnless(_server_up(), f"no FileEngine server reachable at {SERVER}")
class TestFullIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Admin identity is the system_admin *role* (username is arbitrary).
        # directory=False: this suite drives the core's own surface, including
        # its role table (test_41); role reads from the directory are covered by
        # test_directory_roles.py.
        cls.admin = ManagedFiles(user_name="admin_user", user_roles=["system_admin"],
                                 server_address=SERVER, tenant="default", directory=False)
        cls.suffix = f"{int(time.time())}_{os.getpid()}"
        cls.ws = cls.admin.mkdir("", f"pyit_{cls.suffix}")
        assert cls.ws, "could not create workspace (is system_admin honored?)"

    @classmethod
    def tearDownClass(cls):
        try:
            # Best-effort cleanup: removing the (non-empty) workspace may be
            # rejected by the core, which now raises rather than returning False.
            cls.admin.remove(cls.ws)
        except FileEngineError:
            pass
        finally:
            cls.admin.close()

    def _mkfile(self, name, content=b"data"):
        f = self.admin.touch(self.ws, name)
        self.assertTrue(f)
        self.assertIsNot(self.admin.put(f, content), False)
        return f

    # -- connectivity / root aliasing -------------------------------------
    def test_00_storage_usage(self):
        su = self.admin.get_storage_usage()
        self.assertIsNotNone(su)
        self.assertGreater(su.total_space, 0)

    def test_01_root_aliases(self):
        a = self.admin.dir("")
        b = self.admin.dir(ZERO_UID)
        self.assertIsInstance(a, list)
        self.assertIsInstance(b, list)
        self.assertEqual(len(a), len(b))
        d = self.admin.mkdir(ZERO_UID, f"pyit_zero_{self.suffix}")
        self.assertTrue(d)
        names = [e.name for e in self.admin.dir("")]
        self.assertIn(f"pyit_zero_{self.suffix}", names)
        self.admin.remove(d)

    # -- filesystem -------------------------------------------------------
    def test_10_mkdir_touch_stat_exists(self):
        d = self.admin.mkdir(self.ws, "sub")
        self.assertTrue(d)
        f = self._mkfile("a.txt", b"hello")
        self.assertTrue(self.admin.entity_exists(f))
        self.assertFalse(self.admin.entity_exists("deadbeef-0000-0000-0000-000000000000"))
        self.assertTrue(self.admin.stat(d).is_dir)
        self.assertFalse(self.admin.stat(f).is_dir)
        self.assertEqual(self.admin.get_parent(f), self.ws)

    def test_11_get_roundtrip(self):
        f = self._mkfile("rt.txt", b"roundtrip-content")
        self.assertEqual(self.admin.get(f).getvalue(), b"roundtrip-content")

    def test_12_rename_move_copy(self):
        f = self._mkfile("orig.txt", b"x")
        self.assertTrue(self.admin.rename(f, "renamed.txt"))
        self.assertEqual(self.admin.stat(f).name, "renamed.txt")
        sub = self.admin.mkdir(self.ws, "movedst")
        self.assertTrue(self.admin.copy(f, sub))
        self.assertIn("renamed.txt", [e.name for e in self.admin.dir(sub)])
        sub2 = self.admin.mkdir(self.ws, "movedst2")
        self.assertTrue(self.admin.move(f, sub2))
        self.assertEqual(self.admin.get_parent(f), sub2)

    def test_13_copy_move_subtree_guard(self):
        parent = self.admin.mkdir(self.ws, "guard")
        child = self.admin.mkdir(parent, "child")
        # A rejected mutation now raises a typed error instead of returning False.
        with self.assertRaises(FileEngineError):
            self.admin.copy(parent, child)   # would recurse -> rejected
        with self.assertRaises(FileEngineError):
            self.admin.move(parent, child)   # cycle -> rejected
        # server must still be alive
        self.assertIsNotNone(self.admin.get_storage_usage())

    def test_14_recursive_dir_copy(self):
        src = self.admin.mkdir(self.ws, "rcsrc")
        self._inner = self.admin.touch(src, "inner.txt")
        self.admin.put(self._inner, b"inner")
        dst = self.admin.mkdir(self.ws, "rcdst")
        self.assertTrue(self.admin.copy(src, dst))
        copied = [e for e in self.admin.dir(dst) if e.name == "rcsrc"]
        self.assertEqual(len(copied), 1)
        self.assertIn("inner.txt", [e.name for e in self.admin.dir(copied[0].uid)])

    def test_15_soft_delete_lsd_undelete(self):
        d = self.admin.mkdir(self.ws, "delbox")
        f = self.admin.touch(d, "gone.txt")
        self.admin.put(f, b"bye")
        self.assertTrue(self.admin.remove(f))
        self.assertNotIn("gone.txt", [e.name for e in self.admin.dir(d)])           # hidden
        with_del = self.admin.dir(d, show_deleted=True)
        self.assertIn("gone.txt", [e.name for e in with_del])  # lsd
        # the deleted flag is carried through: the soft-deleted entry is marked,
        # while any live sibling is not.
        gone = next(e for e in with_del if e.name == "gone.txt")
        self.assertTrue(gone.deleted)
        self.assertTrue(self.admin.undelete_file(f))
        restored = self.admin.dir(d, show_deleted=True)
        self.assertFalse(next(e for e in restored if e.name == "gone.txt").deleted)
        self.assertIn("gone.txt", [e.name for e in self.admin.dir(d)])

    def test_16_folder_mtime_is_newest_descendant(self):
        # A folder's mtime is the newest file anywhere beneath it, recursively
        # through subfolders — reported identically by stat() and dir() listings
        # (WebDAV / REST / MCP all read these). An empty folder keeps its own time.
        top = self.admin.mkdir(self.ws, "mt_top")
        sub = self.admin.mkdir(top, "mt_sub")
        empty_mtime = self.admin.stat(top).modified_at
        time.sleep(1)
        f = self.admin.touch(sub, "leaf.txt")
        self.admin.put(f, b"deep content")
        leaf = self.admin.stat(f).modified_at
        # The file two levels down sets the mtime of its folder AND the top folder.
        self.assertEqual(self.admin.stat(sub).modified_at, leaf)
        self.assertEqual(self.admin.stat(top).modified_at, leaf)
        self.assertGreater(leaf, empty_mtime)
        # The directory listing agrees with stat for the folder entry.
        entries = {e.name: e for e in self.admin.dir(self.ws)}
        self.assertEqual(entries["mt_top"].modified_at, leaf)
        # A newer file elsewhere in the subtree advances the top folder's mtime.
        time.sleep(1)
        f2 = self.admin.touch(top, "sibling.txt")
        self.admin.put(f2, b"newer")
        newer = self.admin.stat(f2).modified_at
        self.assertEqual(self.admin.stat(top).modified_at, newer)
        self.assertGreater(newer, leaf)

    def test_17_folder_modified_by_is_newest_descendant_reviser(self):
        # A folder's "modified by" tracks the reviser of the newest file in its
        # subtree, just like its mtime — NOT the folder's owner. Use a distinct
        # user for the newest write so it can't be confused with the owner.
        top = self.admin.mkdir(self.ws, "mb_top")          # owner = the admin identity
        sub = self.admin.mkdir(top, "mb_sub")
        bob = ManagedFiles(user_name="reviser_bob", user_roles=["system_admin"],
                           server_address=SERVER, tenant="default")
        fb = bob.touch(sub, "by-bob.txt")                  # newest file, revised by bob
        bob.put(fb, b"content by bob")
        e = {x.name: x for x in self.admin.dir(self.ws)}["mb_top"]
        self.assertEqual(e.modified_by, "reviser_bob")     # the reviser, not the owner
        self.assertEqual(e.modified_at, self.admin.stat(fb).modified_at)
        bob.close()

    # -- versioning -------------------------------------------------------
    def test_20_versions_restore_purge(self):
        f = self._mkfile("ver.txt", b"v1")
        time.sleep(1); self.admin.put(f, b"v2")
        time.sleep(1); self.admin.put(f, b"v3")
        revs = self.admin.revisions(f)
        self.assertGreaterEqual(len(revs), 3)
        self.assertEqual(self.admin.get(f, back=1).getvalue(), b"v2")  # one back
        self.assertTrue(self.admin.restore_to_version(f, revs[1].version))
        self.assertTrue(self.admin.purge_old_versions(f, 1))
        self.assertLessEqual(len(self.admin.revisions(f)), 1)

    # -- metadata ---------------------------------------------------------
    def test_30_metadata(self):
        f = self._mkfile("meta.txt", b"m")
        self.assertTrue(self.admin.set_metadata_value(f, "color", "blue"))
        self.assertEqual(self.admin.get_metadata_value(f, "color"), "blue")
        self.assertEqual(self.admin.get_metadata_values(f).get("color"), "blue")
        self.assertEqual(self.admin.get_all_metadata_for_version(f, "current").get("color"), "blue")
        self.assertEqual(self.admin.get_metadata_for_version(f, "current", "color"), "blue")
        self.assertTrue(self.admin.delete_metadata_value(f, "color"))
        # A now-absent metadata key raises NotFoundError (was: returned None).
        with self.assertRaises(NotFoundError):
            self.admin.get_metadata_value(f, "color")

    # -- permissions / ACL ------------------------------------------------
    def test_40_permission_letters_and_deny(self):
        f = self._mkfile("acl.txt", b"a")
        dave = f"dave_{self.suffix}"            # a principal no earlier run granted
        # READ is granted to everyone by the read-by-default baseline, so a READ
        # check after a READ grant proves nothing; the other letters must start
        # out DENIED or the grant loop below cannot fail. (EXECUTE is left out:
        # parent traversal may grant it by default — unverified without a core.)
        for letter in ("w", "d", "m"):
            self.assertFalse(self.admin.check_permission(f, letter, user=dave, roles=[]), letter)
        for letter in ("r", "w", "x", "d", "m"):
            self.assertTrue(self.admin.grant_permission(f, dave, letter))
            self.assertTrue(self.admin.check_permission(f, letter, user=dave, roles=[]))
        # ALLOW then DENY -> denied; revoke DENY -> allowed again
        self.admin.grant_permission(f, "erin", "r")
        self.admin.grant_permission(f, "erin", "r", effect="deny")
        self.assertFalse(self.admin.check_permission(f, "r", user="erin", roles=[]))
        self.admin.revoke_permission(f, "erin", "r", effect="deny")
        self.assertTrue(self.admin.check_permission(f, "r", user="erin", roles=[]))

    def test_405_effective_permissions(self):
        f = self._mkfile("eff.txt", b"a")
        # The effective set reflects exactly the granted permissions.
        for letter in ("r", "w", "x"):
            self.assertTrue(self.admin.grant_permission(f, "frank", letter))
        eff = set(self.admin.get_effective_permissions(f, user="frank", roles=[]))
        self.assertTrue({"READ", "WRITE", "EXECUTE"}.issubset(eff))
        self.assertNotIn("DELETE", eff)
        # A principal with no grants gets nothing of frank's grants.
        nobody = set(self.admin.get_effective_permissions(f, user="nobody", roles=[]))
        self.assertNotIn("WRITE", nobody)
        self.assertNotIn("MANAGE_ACL", nobody)
        # DENY removes a permission from the effective set.
        self.admin.grant_permission(f, "grace", "r")
        self.assertIn("READ", self.admin.get_effective_permissions(f, user="grace", roles=[]))
        self.admin.grant_permission(f, "grace", "r", effect="deny")
        self.assertNotIn("READ", self.admin.get_effective_permissions(f, user="grace", roles=[]))

    def test_406_claim_based_acl(self):
        # ABAC: grant to a "claim:key=value" principal; the decision then
        # depends on the requester's auth claims, not their user/roles.
        f = self._mkfile("claim.txt", b"a")
        self.assertTrue(
            self.admin.grant_permission(f, "claim:department=engineering", "r"))
        self.assertTrue(
            self.admin.grant_permission(f, "claim:department=engineering", "w"))

        eng = [("department", "engineering")]
        sales = [("department", "sales")]

        # A requester presenting the matching claim is granted.
        self.assertTrue(
            self.admin.check_permission(f, "r", user="ivy", roles=[], claims=eng))
        eff = set(self.admin.get_effective_permissions(
            f, user="ivy", roles=[], claims=eng))
        self.assertTrue({"READ", "WRITE"}.issubset(eff))

        # Different claim value, or no claims at all -> no claim-granted bits.
        # READ is granted to everyone by the read-by-default baseline, so the
        # claim's effect is witnessed by WRITE rather than READ.
        self.assertFalse(
            self.admin.check_permission(f, "w", user="ivy", roles=[], claims=sales))
        self.assertFalse(
            self.admin.check_permission(f, "w", user="ivy", roles=[], claims=[]))
        self.assertNotIn("WRITE", set(self.admin.get_effective_permissions(
            f, user="ivy", roles=[], claims=[])))

        # A matching DENY claim overrides an ALLOW from elsewhere.
        self.admin.grant_permission(f, "claim:status=quarantined", "r", effect="deny")
        denied = [("department", "engineering"), ("status", "quarantined")]
        self.assertFalse(
            self.admin.check_permission(f, "r", user="ivy", roles=[], claims=denied))

    def test_41_role_based_grant(self):
        f = self._mkfile("rbac.txt", b"a")
        role = f"editors_{self.suffix}"
        # Membership lives in the directory: the core refuses role-table writes
        # (FAILED_PRECONDITION) rather than answer success for a change nothing
        # reads. Nothing is created, so nothing needs cleaning up.
        for write in (lambda: self.admin.create_role(role),
                      lambda: self.admin.assign_user_to_role("carol", role),
                      lambda: self.admin.remove_user_from_role("carol", role),
                      lambda: self.admin.delete_role(role)):
            with self.assertRaises(FileEngineError) as ctx:
                write()
            self.assertIn("managed in the directory", str(ctx.exception))
        self.assertNotIn(role, self.admin.get_all_roles())
        # The real path: roles travel on the request, as the doors attach them.
        self.assertTrue(self.admin.grant_permission(f, f"role:{role}", "r"))
        self.assertTrue(self.admin.check_permission(f, "r", user="carol", roles=[role]))

    # -- diagnostics ------------------------------------------------------
    def test_50_tenant_storage(self):
        ts = self.admin.get_tenant_storage()
        self.assertGreaterEqual(ts.active.bytes, 0)
        self.assertGreater(ts.measured_at, 0)

    # -- typed exceptions -------------------------------------------------
    def test_60_typed_exceptions(self):
        bogus = "deadbeef-0000-0000-0000-000000000000"
        # Reads against a missing entity raise NotFoundError...
        with self.assertRaises(NotFoundError):
            self.admin.stat(bogus)
        with self.assertRaises(NotFoundError):
            self.admin.get(bogus)
        # ...but predicates still answer without raising.
        self.assertFalse(self.admin.entity_exists(bogus))
        self.assertFalse(self.admin.is_dir(bogus))
        # The raised error carries structured context. (This was a bare
        # try/except: had stat() stopped raising, none of the asserts ran.)
        with self.assertRaises(NotFoundError) as caught:
            self.admin.stat(bogus)
        e = caught.exception
        self.assertEqual(e.operation, "stat")
        self.assertEqual(e.uid, bogus)
        self.assertFalse(e.transient)


if __name__ == '__main__':
    unittest.main()
