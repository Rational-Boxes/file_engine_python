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

"""Role membership, read from the directory (LDAP).

Membership lives in LDAP: a role is a ``groupOfNames`` at
``cn=<role>,ou=<tenant>,<tenant_base>`` whose ``member`` values are user DNs.
The core never stores it — roles travel on each request — so the core's own
role table is empty and asking the core who holds a role answers "nobody".
The role lookups of :class:`~fileengine.ManagedFiles` therefore read here when
a directory is configured, and the LDAP dependency stays out of the core.

The rules are the HTTP bridge's (``http_bridge/include/tenant_role_policy.h``),
so every door gives the same answer:

* a role is per tenant — only ``ou=<tenant>`` is searched;
* reserved names (``system_*``, ``tenant_admin``, ``erasure_admin``,
  ``accountability_reader``) confer nothing as groups;
* ``administrators`` gives ``tenant_admin`` and ``erasure_admins`` gives
  ``erasure_admin``, and asking for the members of a derived name lists the
  group it comes from;
* a role's members are the people under the user base, never the bind-DN
  placeholder a ``groupOfNames`` needs or a machine account.

Configured from arguments or the shared ``FILEENGINE_LDAP_*`` environment.
Needs ``ldap3`` (``pip install fileengine-client[directory]``), imported only
when a lookup is made.
"""
from __future__ import annotations

import os
from typing import List, Optional, Tuple

from .exceptions import OperationError, ServiceUnavailableError

RESERVED_PREFIX = "system_"
CORE_ONLY_ROLES = frozenset({"tenant_admin", "erasure_admin", "accountability_reader"})
#: Directory group -> the role it also gives.
ROLE_ALIASES = (("administrators", "tenant_admin"), ("erasure_admins", "erasure_admin"))
DEFAULT_MEMBER_LIMIT = 500
MAX_MEMBER_LIMIT = 1000


def normalise_role_name(name) -> str:
    """Lower case, inner whitespace collapsed, ends trimmed (how LDAP compares a cn)."""
    return " ".join(str(name or "").split()).lower()


def is_reserved_role(name) -> bool:
    n = normalise_role_name(name)
    return bool(n) and (n.startswith(RESERVED_PREFIX) or n in CORE_ONLY_ROLES)


def effective_roles(groups) -> List[str]:
    """A user's roles from their group names: reserved names dropped, the
    derived roles added. Sorted, without duplicates."""
    out = set()
    for g in groups:
        if not g or is_reserved_role(g):
            continue
        out.add(g)
        for group, role in ROLE_ALIASES:
            if normalise_role_name(g) == group:
                out.add(role)
    return sorted(out)


def group_for_role(role) -> str:
    """The group whose members hold ``role``, or "" when nobody can."""
    n = normalise_role_name(role)
    for group, derived in ROLE_ALIASES:
        if n == derived:
            return group
    if not n or is_reserved_role(n):
        return ""
    return n


def is_person_dn(dn: str, user_base: str, bind_dn: str) -> bool:
    """A member DN to list: strictly under the user base, and not the bind DN."""
    d, base = (dn or "").strip().lower(), (user_base or "").strip().lower()
    if not d or not base or d == (bind_dn or "").strip().lower():
        return False
    return d.endswith("," + base)


class Directory:
    """Read-only role lookups against the directory, as a service (one bind
    per call with the configured account; no user's password is involved)."""

    def __init__(self, endpoint: str, bind_dn: str = "", bind_password: str = "",
                 user_base: str = "ou=users,dc=rationalboxes,dc=com",
                 tenant_base: str = "ou=tenants,dc=rationalboxes,dc=com",
                 timeout: float = 10.0):
        if not endpoint:
            raise ValueError("a directory endpoint is required")
        self.endpoint = endpoint
        self.bind_dn = bind_dn
        self.bind_password = bind_password
        self.user_base = user_base
        self.tenant_base = tenant_base
        self.timeout = timeout

    @classmethod
    def from_env(cls, env=None) -> Optional["Directory"]:
        """The directory named by ``FILEENGINE_LDAP_ENDPOINT`` and friends, or
        None when no endpoint is set."""
        env = os.environ if env is None else env
        endpoint = (env.get("FILEENGINE_LDAP_ENDPOINT") or "").strip()
        if not endpoint:
            return None
        return cls(endpoint,
                   bind_dn=env.get("FILEENGINE_LDAP_BIND_DN", ""),
                   bind_password=env.get("FILEENGINE_LDAP_BIND_PASSWORD", ""),
                   user_base=env.get("FILEENGINE_LDAP_USER_BASE") or "ou=users,dc=rationalboxes,dc=com",
                   tenant_base=env.get("FILEENGINE_LDAP_TENANT_BASE") or "ou=tenants,dc=rationalboxes,dc=com")

    # -- plumbing ---------------------------------------------------------
    def _connect(self, operation: str):
        try:
            from ldap3 import Connection, Server
        except ImportError as e:  # pragma: no cover - packaging
            raise OperationError("role lookups need the ldap3 package "
                                 "(pip install fileengine-client[directory])",
                                 operation=operation) from e
        from ldap3.core.exceptions import LDAPException
        try:
            server = Server(self.endpoint, connect_timeout=max(1, int(self.timeout)))
            return Connection(server, self.bind_dn or None, self.bind_password or None,
                              auto_bind=True, receive_timeout=max(1, int(self.timeout)), read_only=True)
        except LDAPException as e:
            raise ServiceUnavailableError(f"the directory is unreachable: {e}",
                                          operation=operation) from e

    def _tenant_base(self, tenant: str) -> str:
        from ldap3.utils.dn import escape_rdn
        return f"ou={escape_rdn(tenant or 'default')},{self.tenant_base}"

    @staticmethod
    def _run(operation: str, fn):
        from ldap3.core.exceptions import LDAPException, LDAPNoSuchObjectResult
        try:
            return fn()
        except LDAPNoSuchObjectResult:
            return None
        except LDAPException as e:
            raise OperationError(f"directory lookup failed: {e}", operation=operation) from e

    # -- lookups ----------------------------------------------------------
    def roles_for_user(self, user: str, tenant: str) -> List[str]:
        """The roles ``user`` (a uid or an email) holds in ``tenant``; [] when
        they are not a member there or do not exist."""
        from ldap3 import SUBTREE
        from ldap3.utils.conv import escape_filter_chars
        ident = (user or "").strip()
        if not ident:
            return []
        conn = self._connect("get_roles_for_user")
        try:
            def go():
                q = escape_filter_chars(ident)
                conn.search(self.user_base, f"(|(uid={q})(mail={q}))",
                            search_scope=SUBTREE, attributes=["uid"], size_limit=2)
                if not conn.entries:
                    return []
                dn = conn.entries[0].entry_dn
                conn.search(self._tenant_base(tenant),
                            f"(&(objectClass=groupOfNames)(member={escape_filter_chars(dn)}))",
                            search_scope=SUBTREE, attributes=["cn"])
                return effective_roles(str(e.cn.value) for e in conn.entries if "cn" in e)
            return self._run("get_roles_for_user", go) or []
        finally:
            conn.unbind()

    def users_for_role(self, role: str, tenant: str, limit: int = DEFAULT_MEMBER_LIMIT
                       ) -> Tuple[List[str], bool]:
        """The uids of the people in ``role`` of ``tenant`` (sorted, at most
        ``limit``, 1..1000) and whether the list was cut short."""
        from ldap3 import BASE, SUBTREE
        from ldap3.utils.conv import escape_filter_chars
        group = group_for_role(role)
        if not group:
            return [], False
        limit = max(1, min(int(limit or DEFAULT_MEMBER_LIMIT), MAX_MEMBER_LIMIT))
        conn = self._connect("get_users_for_role")
        try:
            def go():
                conn.search(self._tenant_base(tenant),
                            f"(&(objectClass=groupOfNames)(cn={escape_filter_chars(group)}))",
                            search_scope=SUBTREE, attributes=["member"])
                dns = []
                for e in conn.entries:
                    for dn in (e.member.values if "member" in e else []):
                        if dn not in dns and is_person_dn(dn, self.user_base, self.bind_dn):
                            dns.append(dn)
                uids, truncated = set(), False
                for dn in dns:
                    # A dangling member (deleted user) finds nothing and is skipped.
                    conn.search(dn, "(objectClass=*)", search_scope=BASE, attributes=["uid"])
                    if conn.entries and "uid" in conn.entries[0] and conn.entries[0].uid.value:
                        uid = str(conn.entries[0].uid.value)
                        if uid in uids:
                            continue
                        if len(uids) >= limit:
                            # Cut short only when a real person is left out,
                            # not when every remaining member is dangling.
                            truncated = True
                            break
                        uids.add(uid)
                return sorted(uids), truncated
            return self._run("get_users_for_role", go) or ([], False)
        finally:
            conn.unbind()

    def all_roles(self, tenant: str) -> List[str]:
        """Every role defined in ``tenant``, reserved names left out. Sorted."""
        from ldap3 import SUBTREE
        conn = self._connect("get_all_roles")
        try:
            def go():
                conn.search(self._tenant_base(tenant), "(objectClass=groupOfNames)",
                            search_scope=SUBTREE, attributes=["cn"], size_limit=MAX_MEMBER_LIMIT)
                return sorted({str(e.cn.value) for e in conn.entries
                               if "cn" in e and e.cn.value and not is_reserved_role(e.cn.value)})
            return self._run("get_all_roles", go) or []
        finally:
            conn.unbind()
