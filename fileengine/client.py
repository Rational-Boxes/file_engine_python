"""
FileEngine gRPC Client

Provides a Python interface to the FileEngine gRPC service.

This client targets the canonical ``fileengine_rpc`` protocol defined in
``file_engine_core/proto/fileservice.proto`` (the C++ FileService server),
exposing a familiar filesystem-like API backed by the gRPC service, with
UUID file identification and timestamp-string versioning.

The filesystem root may be referenced either as the empty string ``""`` or as
the all-zeros UUID ``00000000-0000-0000-0000-000000000000``.
"""

import grpc
import io
import logging
import time
from datetime import datetime
from typing import Dict, List, Optional, Union

from pydantic import BaseModel, Field

from . import fileservice_pb2
from . import fileservice_pb2_grpc

# Erasure states, as strings rather than enum ints at the API surface: callers
# branch on "is it complete", and an int that silently means INITIATED when a
# field is absent is exactly how a partial erasure gets read as a finished one.
_ERASURE_STATE = {
    fileservice_pb2.ERASURE_INITIATED: "initiated",
    fileservice_pb2.ERASURE_COMPLETE: "complete",
    fileservice_pb2.ERASURE_FAILED: "failed",
}
from .exceptions import (
    FileEngineError, FileSystemError,
    ServerUnreachableError, ServiceUnavailableError, WriteUnavailableError,
    AuthenticationError, PermissionDeniedError,
    NotFoundError, AlreadyExistsError, InvalidRequestError, OperationError,
)
from .service_token import authenticated_channel, load_service_token
from .directory import Directory

log = logging.getLogger("fileengine.client")

ROOT_UID = ""
ZERO_UID = "00000000-0000-0000-0000-000000000000"

# Single-letter permission aliases, matching the CLI.
_PERM_LETTERS = {
    'r': 'READ', 'w': 'WRITE', 'x': 'EXECUTE', 'd': 'DELETE',
    'l': 'LIST_DELETED', 'u': 'UNDELETE', 'v': 'VIEW_VERSIONS',
    'b': 'RETRIEVE_BACK_VERSION', 's': 'RESTORE_TO_VERSION',
    'm': 'MANAGE_ACL', 'i': 'ACL_INHERIT',
}


class FileType:
    """File type constants (mirror of the proto ``FileType`` enum)."""
    REGULAR_FILE = fileservice_pb2.REGULAR_FILE
    DIRECTORY = fileservice_pb2.DIRECTORY
    SYMLINK = fileservice_pb2.SYMLINK


class FileInfo(BaseModel):
    """File metadata information (mirror of the proto ``FileInfo``)."""
    uid: str
    name: str
    parent_uid: str = ""
    type: int = FileType.REGULAR_FILE
    size: int = 0
    owner: str = ""
    permissions: int = 0
    created_at: Optional[datetime] = None
    modified_at: Optional[datetime] = None
    version: str = ""
    rendition_count: int = 0  # hidden child renditions (files only; 0 for dirs)

    @property
    def is_dir(self) -> bool:
        return self.type == FileType.DIRECTORY

    @property
    def has_renditions(self) -> bool:
        """True if this file has hidden alternate-format renditions."""
        return self.rendition_count > 0


class DirectoryEntry(BaseModel):
    """Directory entry information (mirror of the proto ``DirectoryEntry``)."""
    uid: str
    name: str
    type: int = FileType.REGULAR_FILE
    size: int = 0
    created_at: Optional[datetime] = None
    modified_at: Optional[datetime] = None
    version_count: int = 0
    rendition_count: int = 0  # hidden child renditions (files only; 0 for dirs)
    deleted: bool = False     # soft-deleted (only set by dir(show_deleted=True))
    owner: str = ""           # owning user (from the metadata DB)
    created_by: str = ""      # creator = first revision author (else owner)
    modified_by: str = ""     # latest reviser = last revision author (else owner)

    @property
    def is_container(self) -> bool:
        return self.type == FileType.DIRECTORY

    @property
    def has_renditions(self) -> bool:
        """True if this file entry has hidden alternate-format renditions."""
        return self.rendition_count > 0


class Revision(BaseModel):
    """A single stored version of a file."""
    version: str  # timestamp string, e.g. "20260619_152218.171"
    name: str
    #: Who uploaded THIS version, as recorded by the core.
    #:
    #: This used to be filled with the *calling* user, which meant anything
    #: trusting it got a confident wrong answer — every version appeared to have
    #: been uploaded by whoever happened to be listing them. It now comes from
    #: the version row itself, and is empty when the core has no record (rows
    #: written before the field was populated).
    user: str = ""


class StorageUsage(BaseModel):
    """The node's cache disk, in bytes. Host-level and shared by every tenant;
    a tenant's own figures are ``get_tenant_storage()``."""
    total_space: int
    used_space: int
    available_space: int
    usage_percentage: float


class StorageClass(BaseModel):
    """One class of stored content: logical bytes of every version, files, versions."""
    bytes: int
    files: int
    versions: int


class TenantStorage(BaseModel):
    """The calling tenant's own stored content (F4), as the usage accounting counts it."""
    active: StorageClass
    deleted: StorageClass       # in the bin
    renditions: StorageClass    # previews, markup and other derived files
    measured_at: int            # Unix seconds; the server caches for ~5 minutes


class RangeInfo(BaseModel):
    """What the server said about a ranged read (storage_pipeline.md SR-12/13).

    It arrives on the FIRST frame of a download stream and is zero on the rest,
    so a reader that wants it must not throw that frame away. Every field here
    describes PLAINTEXT, never stored bytes — a caller must never have to know
    whether the deployment compresses or encrypts.
    """

    total_size: int = 0
    """Plaintext length of the whole version, whatever range was asked for.

    Worth having even for a whole-file read: answering an HTTP Range needs the
    total, and without this a door has to Stat first. That round-trip is the
    reason a media player asks for "bytes=0-" before it asks for anything else.
    """

    range_start: int = 0
    range_length: int = 0

    ranged: bool = False
    """True when the server actually applied a range. False for a whole-file
    read, INCLUDING one where the caller passed offset=0, length=0."""

    range_method: str = ""
    """"seek" when the cost was proportional to length, "scan" when it was
    proportional to offset+length, "" from a server too old to say.

    Part of the contract rather than diagnostics: a range API that silently
    costs O(offset) is worse than no range API, because callers design against
    the promise instead of the behaviour. Check it before building a scrubbing
    UI on top of this.
    """


class RangeResult(BaseModel):
    """The bytes of a ranged read, with what the server said about them."""

    model_config = {"arbitrary_types_allowed": True}

    data: bytes
    info: RangeInfo


# gRPC transport status code -> exception class. These fire when the RPC itself
# fails (server unreachable, deadline, etc.) rather than the application-level
# success=false path the server uses for most errors.
_STATUS_MAP = {
    grpc.StatusCode.UNAVAILABLE: ServerUnreachableError,
    grpc.StatusCode.DEADLINE_EXCEEDED: ServerUnreachableError,
    grpc.StatusCode.UNAUTHENTICATED: AuthenticationError,
    grpc.StatusCode.PERMISSION_DENIED: PermissionDeniedError,
    grpc.StatusCode.NOT_FOUND: NotFoundError,
    grpc.StatusCode.ALREADY_EXISTS: AlreadyExistsError,
    grpc.StatusCode.INVALID_ARGUMENT: InvalidRequestError,
    grpc.StatusCode.RESOURCE_EXHAUSTED: InvalidRequestError,
}


#: The proto's offset/length fields are int64.
_INT64_MAX = 2**63 - 1


def _validate_range(offset, length, operation, uid=None):
    """Reject a range the server would reject, before spending a round-trip.

    Both must be non-negative; the proto's int64s happily carry a negative and
    the server answers RangeNotSatisfiable, so the only thing sending it buys is
    a slower error with a less specific message.

    A range PAST the end is NOT rejected here. Whether that is empty or an error
    is the server's call and depends on the version's size, which this side does
    not know without a round-trip of its own — and guessing would make the
    client disagree with the server about a boundary case.
    """
    if offset < 0:
        raise InvalidRequestError(f"offset must be >= 0, got {offset}",
                                  operation=operation, uid=uid)
    if length < 0:
        raise InvalidRequestError(f"length must be >= 0 (0 means to the end), got {length}",
                                  operation=operation, uid=uid)
    if offset > _INT64_MAX:
        raise InvalidRequestError(f"offset must fit in int64, got {offset}",
                                  operation=operation, uid=uid)
    if length > _INT64_MAX:
        raise InvalidRequestError(f"length must fit in int64, got {length}",
                                  operation=operation, uid=uid)


def _raise_rpc(err, operation, uid=None):
    """Translate a ``grpc.RpcError`` into the matching typed exception."""
    code = err.code()
    cls = _STATUS_MAP.get(code, ServiceUnavailableError if code == grpc.StatusCode.INTERNAL
                          else FileEngineError)
    detail = (err.details() or "").strip() or str(code)
    raise cls(f"gRPC {operation} failed: {detail}", operation=operation, uid=uid,
              status_code=code) from err


def _classify_server_error(message):
    """Pick the exception class for a server-reported ``error`` string."""
    low = (message or "").lower()
    if "read-only" in low or "readonly" in low:
        return WriteUnavailableError
    if "unavailable" in low:            # e.g. "...database unavailable"
        return ServiceUnavailableError
    if "permission" in low or "not authorized" in low or "forbidden" in low or "access denied" in low:
        return PermissionDeniedError
    if "not found" in low or "does not exist" in low or "no such" in low or "doesn't exist" in low:
        return NotFoundError
    if "already exists" in low:
        return AlreadyExistsError
    if "no file data" in low or "invalid" in low or "malformed" in low:
        return InvalidRequestError
    return None


def _check(resp, operation, uid=None, default_cls=OperationError):
    """Raise a typed exception if ``resp.success`` is false; otherwise return resp.

    ``default_cls`` is used when the server error string matches no known
    pattern (e.g. ``NotFoundError`` for stat/get-style reads).
    """
    if getattr(resp, "success", True):
        return resp
    server_error = (getattr(resp, "error", "") or "").strip()
    cls = _classify_server_error(server_error) or default_cls
    raise cls(server_error or f"{operation} failed", operation=operation, uid=uid,
              server_error=server_error or None)


def _safe_dt(ts):
    """Convert a server epoch-seconds value to a datetime, tolerating the
    out-of-range / wrong-unit values some entries carry. Returns None if the
    value cannot be interpreted as a sane timestamp."""
    if not ts:
        return None
    for divisor in (1, 1_000, 1_000_000, 1_000_000_000):
        try:
            return datetime.fromtimestamp(ts / divisor)
        except (OverflowError, OSError, ValueError):
            continue
    return None


def _coerce_permission(perm):
    """Accept a proto Permission int, an enum name, or a single letter."""
    if isinstance(perm, str):
        key = perm.strip()
        if len(key) == 1 and key.lower() in _PERM_LETTERS:
            key = _PERM_LETTERS[key.lower()]
        return fileservice_pb2.Permission.Value(key.upper())
    return int(perm)


def _coerce_effect(effect):
    """Accept a proto AclEffect int or the strings 'allow'/'deny'."""
    if isinstance(effect, str):
        key = effect.strip().lower()
        if key == 'deny':
            return fileservice_pb2.DENY
        if key == 'allow':
            return fileservice_pb2.ALLOW
        # Never default: a typo for 'deny' must not become an ALLOW.
        raise InvalidRequestError(f"effect must be 'allow' or 'deny', got {effect!r}",
                                  operation="coerce_effect")
    return int(effect)


#: Largest body chunk put in a single gRPC message. Bounded on purpose: a
#: multi-megabyte message monopolises the connection and can exceed a peer's
#: receive limit, so content moves as a series of small messages rather than
#: one large one. 4 MiB is comfortably under every limit in this platform
#: (the core server allows 64 MiB; a grpc-js peer defaults to 4 MiB).
MAX_WIRE_CHUNK = 4 * 1024 * 1024


class ManagedFiles:
    """
    Python adapter for the FileEngine gRPC service that provides a
    filesystem-like interface.

    Authentication is the trusted-upstream model: the user, roles, tenant and
    claims supplied here are sent verbatim in every request's
    ``AuthenticationContext``. Creating directly under the filesystem root, and
    role/ACL administration, require the ``system_admin`` role.
    """

    def __init__(self, db_interface=None, storage_base: str = None, user_roles: list = None,
                 user_name: str = '', log_access: bool = False, permission_resolver=None,
                 s3_config: dict = None, server_address: str = "localhost:50051",
                 tenant: str = "", user_claims: list = None, source_addr: str = "",
                 directory=None):
        """
        Initialize ManagedFiles with a gRPC client.

        Args:
            user_roles: User roles for permissions (default: [])
            user_name: Username for operations
            server_address: gRPC server address (host:port)
            tenant: Tenant for operations (default: "" -> 'default' tenant)
            user_claims: Additional user claims (list of str / (k, v) / dict)
            directory: where role membership is read (get_roles_for_user,
                get_users_for_role, get_all_roles). A
                :class:`~fileengine.directory.Directory`; None (default) uses
                the one named by FILEENGINE_LDAP_ENDPOINT, if any; False asks
                the core's own role table instead (it does not hold the
                directory's membership, so it is normally empty).
            db_interface/storage_base/log_access/permission_resolver/s3_config:
                accepted for backward-compatibility; ignored.
        """
        self.user = user_name or 'user'
        self.roles = user_roles or []
        self.claims = user_claims or []
        self.source_addr = source_addr or ''  # client IP forwarded to the core for audit
        self.log_access = log_access
        self.permissions = permission_resolver
        self.tenant = tenant
        # directory=False is an explicit choice of the core's table: no warning.
        self._core_roles_explicit = directory is False
        if directory is None:
            directory = Directory.from_env()
        self.directory = directory or None

        # Allow large file payloads on unary RPCs (GetFile/GetVersion return the
        # whole file in one message). gRPC's default 4 MiB receive cap otherwise
        # silently fails reads of larger files; match the core's 64 MiB limit.
        # (get() also streams via StreamFileDownload, which is unaffected by this.)
        channel_options = [
            ("grpc.max_receive_message_length", 64 * 1024 * 1024),
            ("grpc.max_send_message_length", 64 * 1024 * 1024),
        ]
        self.channel = grpc.insecure_channel(server_address, options=channel_options)
        # Carry this service's credential on every call, via an interceptor
        # rather than at each of the ~40 call sites — one missed site would be an
        # UNAUTHENTICATED in production rather than an error at build time.
        # A no-op when no token is configured, which is what keeps the SDK usable
        # during the migration. See service_token.py.
        self.channel = authenticated_channel(self.channel)
        self.stub = fileservice_pb2_grpc.FileServiceStub(self.channel)

    def close(self):
        """Close the gRPC connection."""
        if hasattr(self, 'channel'):
            self.channel.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def set_user_information(self, user_name: str = None, roles: list = None, claims: list = None,
                             source_addr: str = None):
        """Set the default user/roles/claims (+ client source IP) for subsequent ops."""
        if user_name:
            self.user = user_name
        if roles is not None:
            self.roles = roles
        if claims is not None:
            self.claims = claims
        if source_addr is not None:
            self.source_addr = source_addr

    def set_permission_resolver(self, permission_resolver):
        """Retained for compatibility; permission resolution is server-side."""
        self.permissions = permission_resolver

    # ------------------------------------------------------------------ #
    # Internal helpers
    # ------------------------------------------------------------------ #
    def _create_auth_context(self, user: str = None, tenant: str = None, roles: list = None,
                             claims: list = None, source_addr: str = None):
        """Build an AuthenticationContext for a request."""
        actual_user = user or self.user
        actual_tenant = tenant if tenant is not None else self.tenant
        actual_roles = roles if roles is not None else self.roles
        actual_claims = claims if claims is not None else self.claims
        actual_source = source_addr if source_addr is not None else self.source_addr

        claims_map = {}
        for claim in (actual_claims or []):
            if isinstance(claim, str):
                claims_map[claim] = claim
            elif isinstance(claim, dict):
                claims_map.update(claim)
            elif isinstance(claim, (tuple, list)) and len(claim) == 2:
                claims_map[claim[0]] = claim[1]

        return fileservice_pb2.AuthenticationContext(
            user=actual_user,
            roles=list(actual_roles or []),
            tenant=actual_tenant,
            claims=claims_map,
            source_addr=actual_source or "",
        )

    # ------------------------------------------------------------------ #
    # Directory operations
    # ------------------------------------------------------------------ #
    def mkdir(self, parent_uuid: str, name: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Create a directory and return the new UID.

        Raises a :class:`FileEngineError` subclass on failure — notably
        :class:`WriteUnavailableError` if the server is temporarily read-only
        (primary-database failover), or :class:`PermissionDeniedError`.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.MakeDirectory(fileservice_pb2.MakeDirectoryRequest(
                parent_uid=parent_uuid, name=name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "mkdir", parent_uuid)
        _check(resp, "mkdir", parent_uuid)
        return resp.uid

    def dir(self, uid, show_deleted: bool = False, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> Union[List[DirectoryEntry], bool]:
        """
        List directory contents.

        ``show_deleted`` routes to the dedicated ``ListDirectoryWithDeleted``
        RPC (plain ``ListDirectory`` filters soft-deleted entries server-side).

        Returns a list of DirectoryEntry (uid, name, is_container, size, mtime,
        ctime, version_count). Raises a :class:`FileEngineError` subclass on
        failure (e.g. :class:`NotFoundError`, :class:`PermissionDeniedError`).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            if show_deleted:
                resp = self.stub.ListDirectoryWithDeleted(
                    fileservice_pb2.ListDirectoryWithDeletedRequest(uid=uid, auth=auth))
            else:
                resp = self.stub.ListDirectory(
                    fileservice_pb2.ListDirectoryRequest(uid=uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "dir", uid)
        _check(resp, "dir", uid, default_cls=NotFoundError)
        return [
            DirectoryEntry(
                uid=e.uid, name=e.name, type=e.type, size=e.size,
                created_at=_safe_dt(e.created_at),
                modified_at=_safe_dt(e.modified_at),
                version_count=e.version_count,
                rendition_count=e.rendition_count,
                deleted=e.deleted,
                owner=e.owner,
                created_by=e.created_by,
                modified_by=e.modified_by,
            )
            for e in resp.entries
        ]

    def list_deleted(self, uid, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Convenience for ``dir(uid, show_deleted=True)``."""
        return self.dir(uid, show_deleted=True, user=user, tenant=tenant, roles=roles, claims=claims)

    # ------------------------------------------------------------------ #
    # File operations
    # ------------------------------------------------------------------ #
    def touch(self, container_uuid: str, name: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Create an empty file and return the new UID.

        Raises a :class:`FileEngineError` subclass on failure (e.g.
        :class:`WriteUnavailableError` during a failover).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.Touch(fileservice_pb2.TouchRequest(
                parent_uid=container_uuid, name=name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "touch", container_uuid)
        _check(resp, "touch", container_uuid)
        return resp.uid

    def put(self, uid: str, payload=None, return_open: bool = False, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """
        Write a new version of a file's content.

        Returns a float timestamp of the write on success. Raises a
        :class:`FileEngineError` subclass on failure — notably
        :class:`WriteUnavailableError` if the server is temporarily read-only
        (primary-database failover).
        """
        if return_open:
            raise NotImplementedError("return_open is not supported in the gRPC client")
        if payload is None:
            payload = b""
        if isinstance(payload, str):
            payload = payload.encode('utf-8')
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.PutFile(fileservice_pb2.PutFileRequest(
                uid=uid, auth=auth, data=payload))
        except grpc.RpcError as e:
            _raise_rpc(e, "put", uid)
        _check(resp, "put", uid)
        return time.time()

    def put_stream(self, uid: str, chunks, user: str = None, tenant: str = None,
                   roles: list = None, claims: list = None,
                   chunk_size: int = MAX_WIRE_CHUNK):
        """Write a new version from an iterable of byte chunks, without ever
        holding the whole file in memory.

        ``put()`` sends the payload in a single ``PutFile`` message, so it is
        bounded by the channel's max message size (64 MiB here) and by however
        much memory the caller can spare. This uses the client-streaming
        ``StreamFileUpload`` RPC instead: the core pulls chunks straight into
        its storage writer and never assembles the file, so length is bounded
        by storage rather than by a message size. It is the same RPC the C++
        http_bridge has always used for ``PUT /v1/files/{uid}/content``.

        ``chunks`` is any iterable of ``bytes`` (a generator is the point).

        **Chunking is enforced here, not merely offered.** Whatever sizes the
        caller yields, this re-splits them so no single gRPC message exceeds
        ``chunk_size`` (default 4 MiB). A caller handing over one 96 MiB buffer
        would otherwise produce one 96 MiB message — congesting the connection
        and blowing the peer's receive limit — which is exactly the failure this
        method exists to remove. Bounded messages are the requirement; a
        generator is just the efficient way to feed them.

        Wire protocol, matching the bridge's client: the FIRST message carries
        ``uid`` + ``auth`` plus the first body chunk; later messages carry data
        only. An empty iterable still sends one message with ``uid`` + ``auth``,
        so the server has a target and writes an empty version rather than
        failing with "No file data received".

        Returns a float timestamp of the write on success. Raises a
        :class:`FileEngineError` subclass on failure — notably
        :class:`WriteUnavailableError` if the server is temporarily read-only
        (primary-database failover).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)

        limit = max(1, int(chunk_size))

        def _bounded():
            """Re-split the caller's chunks so none exceeds ``limit``."""
            for chunk in chunks:
                if chunk is None:
                    continue
                if isinstance(chunk, str):
                    chunk = chunk.encode("utf-8")
                if not chunk:
                    continue          # an empty chunk would end nothing early
                view = memoryview(chunk)
                for start in range(0, len(view), limit):
                    yield bytes(view[start:start + limit])

        def _requests():
            first = True
            for piece in _bounded():
                if first:
                    yield fileservice_pb2.PutFileRequest(
                        uid=uid, auth=auth, data=piece)
                    first = False
                else:
                    yield fileservice_pb2.PutFileRequest(data=piece)
            if first:
                yield fileservice_pb2.PutFileRequest(uid=uid, auth=auth)

        try:
            resp = self.stub.StreamFileUpload(_requests())
        except grpc.RpcError as e:
            _raise_rpc(e, "put_stream", uid)
        _check(resp, "put_stream", uid)
        return time.time()

    def get(self, uid: str, back: int = 0, user: str = None, tenant: str = None,
            roles: list = None, claims: list = None,
            offset: int = 0, length: int = 0):
        """
        Read file content as a BytesIO. ``back`` selects how many versions back
        (0 = latest). Raises a :class:`FileEngineError` subclass on failure
        (e.g. :class:`NotFoundError` if the file or requested version is absent).

        ``offset`` and ``length`` request a byte range over the PLAINTEXT,
        half-open ``[offset, offset+length)``. They are appended to the
        signature and default to ``0, 0``, which is "the whole file" — the
        behaviour every existing caller already gets, unchanged.

        Use :meth:`get_range` instead when you want to know what the server did
        with the request: this returns bytes and throws the metadata away.
        """
        _validate_range(offset, length, "get", uid)
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            if back == 0:
                # Stream the latest version in chunks (no single-message size cap),
                # accumulating into a BytesIO. An error frame (success=False) ends
                # the stream; an empty file simply yields no data chunks.
                buf = io.BytesIO()
                for resp in self.stub.StreamFileDownload(
                        fileservice_pb2.GetFileRequest(
                            uid=uid, auth=auth, offset=offset, length=length)):
                    _check(resp, "get", uid, default_cls=NotFoundError)
                    if resp.data:
                        buf.write(resp.data)
                buf.seek(0)
                return buf

            versions = self.revisions(uid, user=user, tenant=tenant, roles=roles, claims=claims)
            if not versions or len(versions) <= back:
                raise NotFoundError(f"version {back} back does not exist",
                                    operation="get", uid=uid)
            ts = versions[back].version
            if offset or length:
                # GetVersion is unary and carries no range fields, so a ranged
                # read of an older version goes through the streaming RPC, which
                # takes both a version and a range. Doing it here rather than
                # raising means `back=` and `offset=` compose, which is what a
                # caller reading a slice of a previous revision expects.
                buf = io.BytesIO()
                for r in self.stub.StreamFileDownload(
                        fileservice_pb2.GetFileRequest(
                            uid=uid, version_timestamp=ts, auth=auth,
                            offset=offset, length=length)):
                    _check(r, "get", uid, default_cls=NotFoundError)
                    if r.data:
                        buf.write(r.data)
                buf.seek(0)
                return buf
            resp = self.stub.GetVersion(fileservice_pb2.GetVersionRequest(
                uid=uid, version_timestamp=ts, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get", uid)
        _check(resp, "get", uid, default_cls=NotFoundError)
        return io.BytesIO(resp.data)

    def get_stream(self, uid: str, version: str = "", user: str = None,
                   tenant: str = None, roles: list = None, claims: list = None,
                   offset: int = 0, length: int = 0):
        """Yield a version's content as it arrives, without ever holding the
        whole file in memory. ``version`` empty means the current one.

        The counterpart to :meth:`put_stream`. ``get()`` accumulates the whole
        response into a ``BytesIO``, which is fine for a config file and wrong
        for a 4 GiB model: the caller pays the memory even when it only wants to
        pipe the bytes somewhere. This hands back the chunks the server sends.

        Prefer this over ``get(back=N)`` for a specific version: that resolves
        the name to an offset and falls back to the **unary** ``GetVersion``,
        which materialises the file on both sides and is capped by the message
        limit. ``StreamFileDownload`` carries the version on the request, so
        every read has a streaming route.
        """
        _validate_range(offset, length, "get_stream", uid)
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            for resp in self.stub.StreamFileDownload(
                    fileservice_pb2.GetFileRequest(
                        uid=uid, version_timestamp=version or "", auth=auth,
                        offset=offset, length=length)):
                _check(resp, "get_stream", uid, default_cls=NotFoundError)
                if resp.data:
                    yield resp.data
        except grpc.RpcError as e:
            _raise_rpc(e, "get_stream", uid)

    def get_range(self, uid: str, offset: int = 0, length: int = 0,
                  version: str = "", user: str = None, tenant: str = None,
                  roles: list = None, claims: list = None) -> RangeResult:
        """Read a byte range and return it WITH what the server said about it.

        ``offset``/``length`` are over the plaintext, half-open
        ``[offset, offset+length)``; ``length=0`` means "to the end". The
        defaults read the whole file, so this is also the way to learn a
        version's size and whether this deployment can seek, in one call.

        This exists alongside the ``offset=``/``length=`` arguments on
        :meth:`get` and :meth:`get_stream` because those return bytes and drop
        the metadata. :attr:`RangeInfo.range_method` in particular is worth
        reading before you build anything that seeks: it says whether the cost
        was proportional to ``length`` or to ``offset+length``, and a v1 payload
        answers "scan".
        """
        _validate_range(offset, length, "get_range", uid)
        auth = self._create_auth_context(user, tenant, roles, claims)
        buf = io.BytesIO()
        info = RangeInfo()
        first = True
        try:
            for resp in self.stub.StreamFileDownload(
                    fileservice_pb2.GetFileRequest(
                        uid=uid, version_timestamp=version or "", auth=auth,
                        offset=offset, length=length)):
                _check(resp, "get_range", uid, default_cls=NotFoundError)
                if first:
                    # SR-12: the metadata rides the FIRST frame and is zero on
                    # the rest, so it is read once and not overwritten.
                    info = RangeInfo(
                        total_size=resp.total_size,
                        range_start=resp.range_start,
                        range_length=resp.range_length,
                        ranged=resp.ranged,
                        range_method=resp.range_method,
                    )
                    first = False
                if resp.data:
                    buf.write(resp.data)
        except grpc.RpcError as e:
            _raise_rpc(e, "get_range", uid)
        return RangeResult(data=buf.getvalue(), info=info)

    def get_range_stream(self, uid: str, offset: int = 0, length: int = 0,
                         version: str = "", user: str = None, tenant: str = None,
                         roles: list = None, claims: list = None):
        """Like :meth:`get_range`, but yields chunks instead of buffering.

        Yields ``(RangeInfo, bytes)``. The info is the same object every time —
        read it from the first pair and ignore it thereafter — so that a caller
        streaming a large range never has to choose between the metadata and
        bounded memory, which is the choice :meth:`get_range` forces.
        """
        _validate_range(offset, length, "get_range_stream", uid)
        auth = self._create_auth_context(user, tenant, roles, claims)
        info = RangeInfo()
        first = True
        try:
            for resp in self.stub.StreamFileDownload(
                    fileservice_pb2.GetFileRequest(
                        uid=uid, version_timestamp=version or "", auth=auth,
                        offset=offset, length=length)):
                _check(resp, "get_range_stream", uid, default_cls=NotFoundError)
                if first:
                    info = RangeInfo(
                        total_size=resp.total_size,
                        range_start=resp.range_start,
                        range_length=resp.range_length,
                        ranged=resp.ranged,
                        range_method=resp.range_method,
                    )
                    first = False
                if resp.data:
                    yield info, resp.data
        except grpc.RpcError as e:
            _raise_rpc(e, "get_range_stream", uid)

    def entity_exists(self, entity_uid: str, include_deleted: bool = False) -> bool:
        """Return True if the entity exists, False if it does not.

        Non-existence is a normal answer (returns False), but an actual failure
        — server unreachable, read-only window, auth/permission error — raises a
        :class:`FileEngineError` subclass.
        """
        try:
            resp = self.stub.Exists(fileservice_pb2.ExistsRequest(
                uid=entity_uid, auth=self._create_auth_context()))
        except grpc.RpcError as e:
            _raise_rpc(e, "entity_exists", entity_uid)
        _check(resp, "entity_exists", entity_uid)
        return bool(resp.exists)

    def stat(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> FileInfo:
        """Return a FileInfo for the entity.

        Raises :class:`NotFoundError` if the entity does not exist, or another
        :class:`FileEngineError` subclass on other failures. Use
        :meth:`entity_exists` for a non-raising existence check.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.Stat(fileservice_pb2.StatRequest(uid=uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "stat", uid)
        _check(resp, "stat", uid, default_cls=NotFoundError)
        i = resp.info
        return FileInfo(
            uid=i.uid, name=i.name, parent_uid=i.parent_uid, type=i.type,
            size=i.size, owner=i.owner, permissions=i.permissions,
            created_at=_safe_dt(i.created_at),
            modified_at=_safe_dt(i.modified_at),
            version=i.version,
            rendition_count=i.rendition_count)

    def list_renditions(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """List a file's hidden renditions (alternate-format children).

        Renditions are children of a file entity and are hidden from normal
        directory listings; pass the file's UID here to reveal them. Returns a
        list of DirectoryEntry, or False on error. (Equivalent to listing the
        file's UID directly.)
        """
        return self.dir(uid, user=user, tenant=tenant, roles=roles, claims=claims)

    def is_dir(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Return True if the entity is a directory (False if it does not exist).

        Non-existence yields False; other failures (unreachable, read-only, auth)
        propagate as :class:`FileEngineError` subclasses.
        """
        try:
            info = self.stat(uid, user=user, tenant=tenant, roles=roles, claims=claims)
        except NotFoundError:
            return False
        return info.type == fileservice_pb2.DIRECTORY

    def get_file_mtime(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Return the modification time as a datetime, or None if absent."""
        try:
            return self.stat(uid, user=user, tenant=tenant, roles=roles, claims=claims).modified_at
        except NotFoundError:
            return None

    def get_folder_cdate(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Return the creation time as a datetime, or None if absent."""
        try:
            return self.stat(uid, user=user, tenant=tenant, roles=roles, claims=claims).created_at
        except NotFoundError:
            return None

    def file_name(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> list:
        """Return ``[name]`` for the entity, or ``[]`` if it does not exist."""
        try:
            return [self.stat(uid, user=user, tenant=tenant, roles=roles, claims=claims).name]
        except NotFoundError:
            return []

    def get_parent(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> str:
        """Return the parent UID (empty string for root), or '' if absent."""
        try:
            return self.stat(uid, user=user, tenant=tenant, roles=roles, claims=claims).parent_uid
        except NotFoundError:
            return ""

    # ------------------------------------------------------------------ #
    # File manipulation
    # ------------------------------------------------------------------ #
    def move(self, source_uid: str, destination_uid: str, new_name: str = None, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Move an entity under a new parent (optionally renaming it).

        Returns True on success; raises a :class:`FileEngineError` subclass on
        failure (e.g. :class:`WriteUnavailableError` during a failover).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.Move(fileservice_pb2.MoveRequest(
                source_uid=source_uid, destination_parent_uid=destination_uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "move", source_uid)
        _check(resp, "move", source_uid)
        if new_name:
            self.rename(source_uid, new_name, user=user, tenant=tenant, roles=roles, claims=claims)
        return True

    def copy(self, source_uid: str, destination_uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Copy an entity under a new parent (recursive for directories).

        Returns True on success; raises on failure.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.Copy(fileservice_pb2.CopyRequest(
                source_uid=source_uid, destination_parent_uid=destination_uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "copy", source_uid)
        _check(resp, "copy", source_uid)
        return True

    def rename(self, uid: str, new_name: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Rename an entity in place. Returns True on success; raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.Rename(fileservice_pb2.RenameRequest(
                uid=uid, new_name=new_name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "rename", uid)
        _check(resp, "rename", uid)
        return True

    def remove(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """
        Soft-delete an entity. Directories use RemoveDirectory, files use
        RemoveFile. Returns True on success; raises a :class:`FileEngineError`
        subclass on failure.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            info = self.stub.Stat(fileservice_pb2.StatRequest(uid=uid, auth=auth))
            if info.success and info.info.type == fileservice_pb2.DIRECTORY:
                resp = self.stub.RemoveDirectory(
                    fileservice_pb2.RemoveDirectoryRequest(uid=uid, auth=auth))
            else:
                resp = self.stub.RemoveFile(
                    fileservice_pb2.RemoveFileRequest(uid=uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "remove", uid)
        _check(resp, "remove", uid)
        return True

    def undelete_file(self, file_uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Restore a soft-deleted file. Returns True on success; raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.UndeleteFile(fileservice_pb2.UndeleteFileRequest(
                uid=file_uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "undelete_file", file_uid)
        _check(resp, "undelete_file", file_uid)
        return True

    # ------------------------------------------------------------------ #
    # Versioning
    # ------------------------------------------------------------------ #
    def revisions(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> List[Revision]:
        """Return the file's versions as ``Revision`` models, newest first.

        Raises a :class:`FileEngineError` subclass on failure (e.g.
        :class:`NotFoundError` if the file does not exist).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.ListVersions(fileservice_pb2.ListVersionsRequest(uid=uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "revisions", uid)
        _check(resp, "revisions", uid, default_cls=NotFoundError)
        # Prefer `entries`, which carries the uploader. `versions` is the older
        # timestamp-only field, still populated by the core; fall back to it so
        # this keeps working against a core that predates the change — with an
        # empty user rather than a wrong one.
        if resp.entries:
            return [Revision(version=e.version_timestamp, name=uid, user=e.revised_by)
                    for e in resp.entries]
        return [Revision(version=ts, name=uid, user="") for ts in resp.versions]

    def restore_to_version(self, file_uid: str, version_timestamp: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Restore a file to a prior version. Returns the restored version
        string; raises a :class:`FileEngineError` subclass on failure (e.g.
        :class:`WriteUnavailableError` during a failover)."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.RestoreToVersion(fileservice_pb2.RestoreToVersionRequest(
                uid=file_uid, version_timestamp=version_timestamp, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "restore_to_version", file_uid)
        _check(resp, "restore_to_version", file_uid)
        return resp.restored_version

    def purge_old_versions(self, file_uid: str, keep_count: int, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Purge old versions, keeping the ``keep_count`` most recent.
        Returns True on success; raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.PurgeOldVersions(fileservice_pb2.PurgeOldVersionsRequest(
                uid=file_uid, keep_count=keep_count, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "purge_old_versions", file_uid)
        _check(resp, "purge_old_versions", file_uid)
        return True

    # ---------------------------- erasure ----------------------------- #
    # "True delete" (PROPOSAL_accountability_record.md §5.4). Distinct from
    # remove_file, which is a SOFT delete that undelete reverses.

    def erase_file(self, file_uid: str, reason: str = "", retain_name: bool = False,
                   user: str = None, tenant: str = None, roles: list = None,
                   claims: list = None) -> dict:
        """Erase a file: destroy all content, every version, and everything
        derived from it, keeping only the record that it existed.

        Returns the erasure record, NOT a success flag. The core's own copy is
        destroyed synchronously, but derived data lives in other services and
        each must acknowledge before the obligation is met, so the result is
        normally ``state == "initiated"`` with ``awaiting`` naming who is
        outstanding. Treating this as "done" is the false compliance claim the
        whole design exists to avoid — poll ``erasure_status``.

        ``retain_name`` defaults to False: the filename is itself party data.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.EraseFile(fileservice_pb2.EraseFileRequest(
                uid=file_uid, reason=reason, retain_name=retain_name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "erase_file", file_uid)
        _check(resp, "erase_file", file_uid)
        return {
            "erasure_id": resp.erasure_id,
            "state": _ERASURE_STATE.get(resp.state, "initiated"),
            "awaiting": list(resp.awaiting),
        }

    def list_pending_erasures(self, participant: str, limit: int = 0, user: str = None,
                              tenant: str = None, roles: list = None,
                              claims: list = None, all_tenants: bool = True) -> list:
        """Erasures this participant has not acknowledged (§5.4.5).

        Defaults to ALL tenants, deliberately. A consumer knows the tenants it has
        happened to see traffic for, which is not the tenant set: one it has not
        served since starting, or whose events it missed, is invisible to it, and
        an erasure there would sit unacknowledged for ever with nothing saying
        so. The core is the authority, so the core iterates. Acknowledge each
        result with the tenant the result carries, not a fixed one.

        The GUARANTEE path. The event bus is fail-open and drop-oldest, which is
        fine for a notification and unacceptable for a contractual obligation —
        a dropped event would leave this service holding data the platform has
        certified destroyed, silently. Poll this on a timer; a service that
        missed the event, was down, or was restored from a backup converges here
        with no instruction needing to be redelivered.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.ListPendingErasures(fileservice_pb2.ListPendingErasuresRequest(
                participant=participant, limit=limit, auth=auth, all_tenants=all_tenants))
        except grpc.RpcError as e:
            _raise_rpc(e, "list_pending_erasures", participant)
        _check(resp, "list_pending_erasures", participant)
        return [{"erasure_id": e.erasure_id, "uid": e.uid, "tenant": e.tenant,
                 "initiated_at": e.initiated_at} for e in resp.erasures]

    def acknowledge_erasure(self, erasure_id: str, participant: str, complied: bool = True,
                            detail: str = "", user: str = None, tenant: str = None,
                            roles: list = None, claims: list = None) -> str:
        """Report this participant's outcome, closing the erasure when last.

        Acknowledge only what was ACTUALLY destroyed. ``complied=False`` is
        recorded rather than retried into silence: a service that cannot comply
        is an unmet obligation and has to be visible as one, because the
        completion record is what an auditor is shown.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.AcknowledgeErasure(fileservice_pb2.AcknowledgeErasureRequest(
                erasure_id=erasure_id, participant=participant, complied=complied,
                detail=detail, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "acknowledge_erasure", erasure_id)
        _check(resp, "acknowledge_erasure", erasure_id)
        return _ERASURE_STATE.get(resp.state, "initiated")

    def erasure_status(self, erasure_id: str, user: str = None, tenant: str = None,
                       roles: list = None, claims: list = None) -> dict:
        """The attestation record: who erased what, when, and who has confirmed."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetErasureStatus(fileservice_pb2.GetErasureStatusRequest(
                erasure_id=erasure_id, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "erasure_status", erasure_id)
        _check(resp, "erasure_status", erasure_id)
        return {
            "erasure_id": erasure_id,
            "uid": resp.uid,
            "tenant": resp.tenant,
            "state": _ERASURE_STATE.get(resp.state, "initiated"),
            "actor": resp.actor,
            "reason": resp.reason,
            "initiated_at": resp.initiated_at,
            "completed_at": resp.completed_at,
            "acks": [{"participant": a.participant, "acked_at": a.acked_at,
                      "complied": a.complied, "detail": a.detail} for a in resp.acks],
            "awaiting": list(resp.awaiting),
        }

    # ------------------------------------------------------------------ #
    # Metadata
    # ------------------------------------------------------------------ #
    def set_metadata_value(self, uid: str, key: str, value: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Set a metadata value. Returns True; raises on failure (write op)."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.SetMetadata(fileservice_pb2.SetMetadataRequest(
                uid=uid, key=key, value=value, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "set_metadata_value", uid)
        _check(resp, "set_metadata_value", uid)
        return True

    def get_metadata_value(self, uid: str, name: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Return a metadata value. Raises :class:`NotFoundError` if the file or
        key is absent, or another :class:`FileEngineError` subclass on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetMetadata(fileservice_pb2.GetMetadataRequest(
                uid=uid, key=name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_metadata_value", uid)
        _check(resp, "get_metadata_value", uid, default_cls=NotFoundError)
        return resp.value

    def get_metadata_values(self, uid: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> dict:
        """Return all metadata as a dict. Raises on failure (e.g. file absent)."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetAllMetadata(fileservice_pb2.GetAllMetadataRequest(uid=uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_metadata_values", uid)
        _check(resp, "get_metadata_values", uid, default_cls=NotFoundError)
        return dict(resp.metadata)

    def delete_metadata_value(self, uid: str, name: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Delete a metadata value. Returns True; raises on failure (write op)."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.DeleteMetadata(fileservice_pb2.DeleteMetadataRequest(
                uid=uid, key=name, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "delete_metadata_value", uid)
        _check(resp, "delete_metadata_value", uid)
        return True

    def get_metadata_for_version(self, uid: str, version, key: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None):
        """Return a versioned metadata value. Raises :class:`NotFoundError` if
        absent, or another :class:`FileEngineError` subclass on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetMetadataForVersion(fileservice_pb2.GetMetadataForVersionRequest(
                uid=uid, version_timestamp=str(version), key=key, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_metadata_for_version", uid)
        _check(resp, "get_metadata_for_version", uid, default_cls=NotFoundError)
        return resp.value

    def get_all_metadata_for_version(self, uid: str, version, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> dict:
        """Return all versioned metadata as a dict. Raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetAllMetadataForVersion(fileservice_pb2.GetAllMetadataForVersionRequest(
                uid=uid, version_timestamp=str(version), auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_all_metadata_for_version", uid)
        _check(resp, "get_all_metadata_for_version", uid, default_cls=NotFoundError)
        return dict(resp.metadata)

    # ------------------------------------------------------------------ #
    # Permissions / ACL
    # ------------------------------------------------------------------ #
    def list_recent_files(self, limit: int = 50, under_uid: str = "", since_epoch: int = 0,
                          user: str = None, tenant: str = None, roles: list = None,
                          claims: list = None) -> dict:
        """The most recently versioned files this identity may read, newest first.

        Answered by the core in one query rather than assembled by the caller.
        The alternative — reading a projection of file events and then checking
        each row's readability — costs two RPCs per row, and the projection has
        to be fed by an event for every file touched.

        Returns ``{"entries": [...], "examined": int, "scan_truncated": bool}``.
        ``examined`` is how many rows the core looked at before ACL filtering; the
        gap between it and ``len(entries)`` is how much recent activity this
        identity cannot see. ``scan_truncated`` says the page is short because the
        scan bound was reached, not because there is nothing older.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.ListRecentFiles(fileservice_pb2.ListRecentFilesRequest(
                limit=limit, under_uid=under_uid or "", since_epoch=int(since_epoch or 0),
                auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "recent", under_uid or "")
        _check(resp, "recent", under_uid or "")
        return {
            "entries": [
                {
                    "uid": e.uid, "name": e.name, "size": e.size,
                    "version": e.version, "version_count": e.version_count,
                    "modified_at": e.modified_at, "modified_by": e.modified_by,
                    "owner": e.owner,
                }
                for e in resp.entries
            ],
            "examined": resp.examined,
            "scan_truncated": resp.scan_truncated,
        }

    def check_permission(self, resource_uid: str, required_permission, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """
        Check whether the acting identity (user/roles) has a permission on a
        resource. ``required_permission`` accepts a proto Permission int, an
        enum name, or a single letter (r/w/x/d/...).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.CheckPermission(fileservice_pb2.CheckPermissionRequest(
                resource_uid=resource_uid,
                required_permission=_coerce_permission(required_permission),
                auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "check_permission", resource_uid)
        _check(resp, "check_permission", resource_uid)
        return bool(resp.has_permission)

    def get_effective_permissions(self, resource_uid: str, user: str = None, tenant: str = None,
                                  roles: list = None, claims: list = None) -> list:
        """
        Return the principal's full effective permission set on a resource as a
        list of permission names (e.g. ['READ', 'WRITE']) in a single call,
        without accessing the entity. Intended for external systems (e.g. a
        search indexer) that must respect filesystem permissions. The principal
        is (user, roles, claims); returns [] on error or no permissions.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetEffectivePermissions(fileservice_pb2.GetEffectivePermissionsRequest(
                resource_uid=resource_uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_effective_permissions", resource_uid)
        _check(resp, "get_effective_permissions", resource_uid)
        return [fileservice_pb2.Permission.Name(p) for p in resp.permissions]

    def get_resource_acls(self, resource_uid: str, user: str = None, tenant: str = None,
                          roles: list = None, claims: list = None) -> list:
        """Return a resource's OWN explicit ACL rules (not inherited/effective) as a
        list of dicts: ``{'principal': str, 'type': int, 'permissions': int,
        'effect': 'allow'|'deny'}``. ``type`` is the PrincipalType (0 user, 1 role,
        2 group[reserved], 3 other/'everyone', 4 claim) and ``permissions`` is the
        raw permission bitmask. Requires MANAGE_ACL on the resource (or system_admin).
        Raises on failure; returns [] when the resource has no explicit rules.
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetResourceAcls(fileservice_pb2.GetResourceAclsRequest(
                resource_uid=resource_uid, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_resource_acls", resource_uid)
        _check(resp, "get_resource_acls", resource_uid)
        return [
            {"principal": a.principal, "type": a.type, "permissions": a.permissions,
             "effect": "deny" if a.effect == 1 else "allow"}
            for a in resp.acls
        ]

    def grant_permission(self, resource_uid: str, principal: str, permission, effect="allow",
                         user: str = None, tenant: str = None, roles: list = None, claims: list = None,
                         recursive: bool = False, permission_mask: int = 0) -> bool:
        """
        Grant a permission to a principal on a resource. Prefix the principal
        with ``role:`` to target a role, or ``claim:<key>=<value>`` to target an
        attribute-based (ABAC) claim — the rule then matches any requester whose
        auth claims contain that key/value pair. ``effect`` is 'allow' (default)
        or 'deny'. Requires MANAGE_ACL on the resource (or system_admin).
        """
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GrantPermission(fileservice_pb2.GrantPermissionRequest(
                resource_uid=resource_uid, principal=principal,
                permission=_coerce_permission(permission),
                effect=_coerce_effect(effect), auth=auth,
                # `recursive` applies to every descendant in ONE core operation;
                # `permission_mask` sets several bits in one call. Walking the
                # tree from here, or looping over bits, is what these replace.
                recursive=bool(recursive), permission_mask=int(permission_mask or 0)))
        except grpc.RpcError as e:
            _raise_rpc(e, "grant_permission", resource_uid)
        _check(resp, "grant_permission", resource_uid)
        return True

    def revoke_permission(self, resource_uid: str, principal: str, permission, effect="allow",
                          user: str = None, tenant: str = None, roles: list = None, claims: list = None, recursive: bool = False, permission_mask: int = 0) -> bool:
        """Revoke a previously granted permission (mirror of grant_permission).
        Returns True on success; raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.RevokePermission(fileservice_pb2.RevokePermissionRequest(
                resource_uid=resource_uid, principal=principal,
                permission=_coerce_permission(permission),
                recursive=bool(recursive), permission_mask=int(permission_mask or 0),
                effect=_coerce_effect(effect), auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "revoke_permission", resource_uid)
        _check(resp, "revoke_permission", resource_uid)
        return True

    # ------------------------------------------------------------------ #
    # Role management
    # ------------------------------------------------------------------ #
    # Role WRITES. Membership lives in the directory (LDAP), written through
    # ldap_manager's /v1/admin/roles API or the bridge's /v1/roles routes. The
    # core refuses these four with FAILED_PRECONDITION unless it runs with
    # FILEENGINE_ROLE_TABLE_WRITES=true (directory-less test deployments only):
    # its role table is not where membership is read from, so a write there
    # would answer success and change nothing. Each returns True or raises.
    def _role_write(self, rpc: str, operation: str, request) -> bool:
        try:
            resp = getattr(self.stub, rpc)(request)
        except grpc.RpcError as e:
            _raise_rpc(e, operation)
        _check(resp, operation)
        return True

    def create_role(self, role: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Create a role in the core's role table (see the note above)."""
        return self._role_write("CreateRole", "create_role", fileservice_pb2.CreateRoleRequest(
            role=role, auth=self._create_auth_context(user, tenant, roles, claims)))

    def delete_role(self, role: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Delete a role from the core's role table (see the note above)."""
        return self._role_write("DeleteRole", "delete_role", fileservice_pb2.DeleteRoleRequest(
            role=role, auth=self._create_auth_context(user, tenant, roles, claims)))

    def assign_user_to_role(self, target_user: str, role: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Add a user to a role in the core's role table (see the note above)."""
        return self._role_write("AssignUserToRole", "assign_user_to_role",
                                fileservice_pb2.AssignUserToRoleRequest(
                                    user=target_user, role=role,
                                    auth=self._create_auth_context(user, tenant, roles, claims)))

    def remove_user_from_role(self, target_user: str, role: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> bool:
        """Remove a user from a role in the core's role table (see the note above)."""
        return self._role_write("RemoveUserFromRole", "remove_user_from_role",
                                fileservice_pb2.RemoveUserFromRoleRequest(
                                    user=target_user, role=role,
                                    auth=self._create_auth_context(user, tenant, roles, claims)))

    # Role READS come from the directory, which holds membership; the core's
    # role table does not (roles travel on each request), so asking it who is
    # in a role answered "nobody". Without a directory they fall back to the
    # core, with a warning, as before.
    def _role_tenant(self, tenant):
        t = tenant if tenant is not None else self.tenant
        return t or "default"

    def _warn_core_roles(self, operation):
        if not getattr(self, "_warned_core_roles", False):
            self._warned_core_roles = True
            log.warning("%s: no directory configured (FILEENGINE_LDAP_ENDPOINT); reading the "
                        "core's role table, which does not hold the directory's membership",
                        operation)

    def get_roles_for_user(self, target_user: str, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> list:
        """The roles ``target_user`` (a uid or an email) holds in the tenant,
        as sign-in gives them: reserved group names dropped, ``tenant_admin`` /
        ``erasure_admin`` derived from ``administrators`` / ``erasure_admins``.
        ``[]`` for someone who is not a member. Raises on failure."""
        if self.directory is not None:
            return self.directory.roles_for_user(target_user, self._role_tenant(tenant))
        if not self._core_roles_explicit:
            self._warn_core_roles("get_roles_for_user")
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetRolesForUser(fileservice_pb2.GetRolesForUserRequest(user=target_user, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_roles_for_user")
        _check(resp, "get_roles_for_user")
        return list(resp.roles)

    def get_users_for_role(self, role: str, user: str = None, tenant: str = None, roles: list = None,
                           claims: list = None, limit: int = 500) -> list:
        """The uids of the people in ``role`` in the tenant, sorted, at most
        ``limit`` (1..1000). ``tenant_admin`` / ``erasure_admin`` list the
        groups they come from; other reserved names list nobody. Service
        accounts and the group's placeholder entry are left out. Raises on
        failure."""
        if self.directory is not None:
            users, _ = self.directory.users_for_role(role, self._role_tenant(tenant), limit)
            return users
        if not self._core_roles_explicit:
            self._warn_core_roles("get_users_for_role")
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetUsersForRole(fileservice_pb2.GetUsersForRoleRequest(role=role, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_users_for_role")
        _check(resp, "get_users_for_role")
        return list(resp.users)

    def get_all_roles(self, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> list:
        """Every role defined in the tenant (reserved names left out), sorted.
        Raises on failure."""
        if self.directory is not None:
            return self.directory.all_roles(self._role_tenant(tenant))
        if not self._core_roles_explicit:
            self._warn_core_roles("get_all_roles")
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetAllRoles(fileservice_pb2.GetAllRolesRequest(auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_all_roles")
        _check(resp, "get_all_roles")
        return list(resp.roles)

    # ------------------------------------------------------------------ #
    # Administrative
    # ------------------------------------------------------------------ #
    def tenant_state(self, tenant: str) -> dict:
        """The tenant's lifecycle state, from the core's global registry.

        The doors' login check (§3.4c of the deployment-admin proposal). Only
        `live` admits a user; every other state refuses, including
        `provisioning` (a half-built tenant must not be reachable) and
        `decommissioned` (the registry row outlives the data so the name cannot
        be reused, and must not become a way back in).

        Returns ``{"found", "state", "admits", "state_since", "state_by",
        "note"}``. A caller must FAIL CLOSED on anything it does not understand:
        an exception, ``found=False``, or a state it does not recognise all mean
        refuse. `admits` here is the CORE's opinion and is advisory — a door
        should apply its own policy and refuse on disagreement, so that the two
        disagreeing is detectable rather than silently resolved in favour of
        access.
        """
        auth = self._create_auth_context()
        try:
            resp = self.stub.GetTenantState(fileservice_pb2.TenantStateRequest(
                tenant=tenant, auth=auth))
        except grpc.RpcError as e:
            _raise_rpc(e, "tenant_state", tenant)
        _check(resp, "tenant_state", tenant)
        return {
            "found": bool(resp.found),
            "state": str(resp.state or ""),
            "admits": bool(resp.admits),
            "state_since": str(resp.state_since or ""),
            "state_by": str(resp.state_by or ""),
            "note": str(resp.state_note or ""),
        }

    def get_storage_usage(self, user: str = None, tenant: str = None, roles: list = None, claims: list = None) -> Optional[StorageUsage]:
        """Return a ``StorageUsage`` model. Raises on failure."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetStorageUsage(fileservice_pb2.StorageUsageRequest(
                auth=auth, tenant=(tenant if tenant is not None else self.tenant)))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_storage_usage")
        _check(resp, "get_storage_usage")
        return StorageUsage(
            total_space=resp.total_space,
            used_space=resp.used_space,
            available_space=resp.available_space,
            usage_percentage=resp.usage_percentage,
        )

    def get_tenant_storage(self, user: str = None, tenant: str = None, roles: list = None,
                           claims: list = None) -> TenantStorage:
        """The caller's own tenant, by class. Raises on failure.

        ``trigger_sync()`` was removed with this: the server never did anything
        with it, and object-store sync runs on its own."""
        auth = self._create_auth_context(user, tenant, roles, claims)
        try:
            resp = self.stub.GetTenantStorage(fileservice_pb2.TenantStorageRequest(
                auth=auth, tenant=(tenant if tenant is not None else self.tenant)))
        except grpc.RpcError as e:
            _raise_rpc(e, "get_tenant_storage")
        _check(resp, "get_tenant_storage")

        def cls(c):
            return StorageClass(bytes=c.bytes, files=c.files, versions=c.versions)
        return TenantStorage(active=cls(resp.active), deleted=cls(resp.deleted),
                             renditions=cls(resp.renditions), measured_at=resp.measured_at)
