# Copyright (C) 2026 James Hickman
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Role lookups read membership from the directory, not the core's empty table.

The rules are the HTTP bridge's, so the SDK and the REST API agree. The live
part runs against the dev directory (LDAP_URL, default ldap://localhost:1389)
and compares with ldapsearch; it is skipped when that is unreachable.
"""
import os
import re
import shutil
import subprocess
import unittest

from fileengine import ManagedFiles
from fileengine.directory import (Directory, effective_roles, group_for_role,
                                  is_person_dn, is_reserved_role)

LDAP_URL = os.environ.get("LDAP_URL", "ldap://localhost:1389")
BIND_DN = os.environ.get("LDAP_BIND_DN", "cn=admin,dc=rationalboxes,dc=com")
BIND_PW = os.environ.get("LDAP_BIND_PW", "admin")
USER_BASE = "ou=users,dc=rationalboxes,dc=com"
TENANT_BASE = "ou=tenants,dc=rationalboxes,dc=com"


class RulesTest(unittest.TestCase):
    def test_reserved_names_confer_nothing(self):
        for n in ("system_admin", "System_Admin", "tenant_admin", "erasure_admin",
                  "accountability_reader", " SYSTEM_x "):
            self.assertTrue(is_reserved_role(n), n)
        for n in ("users", "administrators", "erasure_admins", "", "systems"):
            self.assertFalse(is_reserved_role(n), n)

    def test_roles_as_sign_in_gives_them(self):
        self.assertEqual(effective_roles(["users", "administrators", "system_admin",
                                          "tenant_admin", "erasure_admins", "users"]),
                         ["administrators", "erasure_admin", "erasure_admins",
                          "tenant_admin", "users"])
        self.assertEqual(effective_roles(["system_admin"]), [])

    def test_derived_names_list_their_groups(self):
        self.assertEqual(group_for_role("tenant_admin"), "administrators")
        self.assertEqual(group_for_role("Erasure_Admin"), "erasure_admins")
        self.assertEqual(group_for_role("system_admin"), "")
        self.assertEqual(group_for_role("accountability_reader"), "")
        self.assertEqual(group_for_role("  Users "), "users")

    def test_only_people_under_the_user_base(self):
        ub, bind = USER_BASE, BIND_DN
        self.assertTrue(is_person_dn("uid=a,ou=users,dc=rationalboxes,dc=com", ub, bind))
        self.assertTrue(is_person_dn("UID=A,OU=Users,DC=rationalboxes,DC=com", ub, bind))
        self.assertFalse(is_person_dn(bind, ub, bind))                       # placeholder
        self.assertFalse(is_person_dn("uid=svc,ou=services,dc=rationalboxes,dc=com", ub, bind))
        self.assertFalse(is_person_dn("uid=a,ou=xusers,dc=rationalboxes,dc=com", ub, bind))
        self.assertFalse(is_person_dn(ub, ub, bind))                          # the base itself

    def test_configured_from_the_shared_environment(self):
        self.assertIsNone(Directory.from_env({}))
        d = Directory.from_env({"FILEENGINE_LDAP_ENDPOINT": "ldap://x:389",
                                "FILEENGINE_LDAP_BIND_DN": "cn=b", "FILEENGINE_LDAP_TENANT_BASE": "ou=t"})
        self.assertEqual((d.endpoint, d.bind_dn, d.tenant_base, d.user_base),
                         ("ldap://x:389", "cn=b", "ou=t", USER_BASE))

    def test_client_reads_roles_from_the_directory_it_is_given(self):
        class Fake:
            def roles_for_user(self, u, t): return [f"{u}@{t}"]
            def users_for_role(self, r, t, limit): return ([f"{r}@{t}:{limit}"], False)
            def all_roles(self, t): return [t]
        c = ManagedFiles(server_address="localhost:1", tenant="acme", directory=Fake())
        try:
            self.assertEqual(c.get_roles_for_user("bob"), ["bob@acme"])
            self.assertEqual(c.get_users_for_role("users", tenant="other", limit=3), ["users@other:3"])
            self.assertEqual(c.get_all_roles(), ["acme"])
        finally:
            c.close()
        c = ManagedFiles(server_address="localhost:1", tenant="", directory=Fake())
        try:
            self.assertEqual(c.get_all_roles(), ["default"])   # "" is the default tenant
        finally:
            c.close()

    def test_directory_false_keeps_the_core_table(self):
        c = ManagedFiles(server_address="localhost:1", directory=False)
        try:
            self.assertIsNone(c.directory)
        finally:
            c.close()


def _ldap_up():
    if not shutil.which("ldapsearch"):
        return False
    r = subprocess.run(["ldapsearch", "-x", "-LLL", "-H", LDAP_URL, "-D", BIND_DN, "-w", BIND_PW,
                        "-b", TENANT_BASE, "-s", "base", "dn"], capture_output=True, text=True)
    return r.returncode == 0


def _ldapsearch(base, filt, attr):
    r = subprocess.run(["ldapsearch", "-x", "-LLL", "-o", "ldif-wrap=no", "-H", LDAP_URL,
                        "-D", BIND_DN, "-w", BIND_PW, "-b", base, filt, attr],
                       capture_output=True, text=True)
    return [m.group(1) for m in re.finditer(rf"^{attr}: (.+)$", r.stdout, re.M)]


@unittest.skipUnless(_ldap_up(), "dev directory not reachable")
class LiveDirectoryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.d = Directory(LDAP_URL, BIND_DN, BIND_PW, USER_BASE, TENANT_BASE)

    def expected_members(self, tenant, group):
        dns = _ldapsearch(f"ou={tenant},{TENANT_BASE}", f"(&(objectClass=groupOfNames)(cn={group}))",
                          "member")
        uids = set()
        for dn in dns:
            if is_person_dn(dn, USER_BASE, BIND_DN):
                uids.update(_ldapsearch(dn, "(objectClass=*)", "uid"))
        return sorted(uids)

    def test_members_match_the_directory(self):
        for tenant in ("default", "filenginetest"):
            got, truncated = self.d.users_for_role("users", tenant)
            self.assertEqual(got, self.expected_members(tenant, "users"), tenant)
            self.assertTrue(got, f"{tenant} users is not empty")
            self.assertFalse(truncated)

    def test_tenant_admin_lists_administrators_and_reserved_lists_nobody(self):
        self.assertEqual(self.d.users_for_role("tenant_admin", "default")[0],
                         self.expected_members("default", "administrators"))
        self.assertEqual(self.d.users_for_role("system_admin", "default"), ([], False))
        self.assertEqual(self.d.users_for_role("nosuchrole", "default"), ([], False))
        self.assertEqual(self.d.users_for_role("users", "nosuchtenant"), ([], False))

    def test_limit_cuts_and_says_so(self):
        full, _ = self.d.users_for_role("users", "default")
        got, truncated = self.d.users_for_role("users", "default", limit=2)
        self.assertEqual(len(got), 2)
        self.assertTrue(truncated)
        self.assertTrue(set(got) <= set(full))

    def test_roles_for_a_user_are_per_tenant(self):
        uid = self.expected_members("default", "administrators")[0]
        roles = self.d.roles_for_user(uid, "default")
        self.assertIn("administrators", roles)
        self.assertIn("tenant_admin", roles)
        self.assertFalse([r for r in roles if r.startswith("system_")])
        self.assertEqual(self.d.roles_for_user("nobody-at-all", "default"), [])
        self.assertEqual(self.d.roles_for_user("*", "default"), [])          # filter injection
        self.assertEqual(self.d.roles_for_user("x)(uid=*", "default"), [])

    def test_a_user_is_found_by_email_too(self):
        mails = _ldapsearch(USER_BASE, "(uid=testuser@rationalboxes.com)", "mail") or \
            ["testuser@rationalboxes.com"]
        self.assertTrue(self.d.roles_for_user(mails[0], "default"))

    def test_all_roles_leave_out_reserved_names(self):
        expected = sorted(c for c in _ldapsearch(f"ou=default,{TENANT_BASE}",
                                                 "(objectClass=groupOfNames)", "cn")
                          if not is_reserved_role(c))
        self.assertEqual(self.d.all_roles("default"), expected)

    def test_an_unreachable_directory_raises(self):
        from fileengine import ServiceUnavailableError
        with self.assertRaises(ServiceUnavailableError):
            Directory("ldap://127.0.0.1:1", BIND_DN, BIND_PW, timeout=2).all_roles("default")


if __name__ == "__main__":
    unittest.main()
