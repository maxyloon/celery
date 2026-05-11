"""NATS result backends for Celery.

All backend classes inherit from :class:`NatsBackend`, which owns the asyncio
event loop, background thread, and NATS client.  Nothing is created at
construction time — everything is lazy, initialised on first use.

URL scheme → backend class routing (registered in ``celery/app/backends.py``):

    ``nats://``        → :class:`NatsKVBackend`  (JetStream Key-Value)
    ``nats+kv://``     → :class:`NatsKVBackend`
    ``nats+object://`` → :class:`NatsObjectBackend`  (JetStream Object Store)
    ``nats+hybrid://`` → :class:`NatsHybridBackend`  (KV + Object Store)
    ``nats+rpc://``    → :class:`NatsRPCBackend`  (Core NATS pub/sub, ephemeral)
"""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import re
import threading
from typing import TYPE_CHECKING

try:
    import nats
    import nats.errors
    import nats.js.errors
    import nats.js.api
    from nats.aio.client import Client
    from nats.js.client import JetStreamContext
except ImportError:
    nats = None
    Client = None
    JetStreamContext = None

from celery.backends.base import BaseKeyValueStoreBackend
from celery.exceptions import BackendStoreError, ImproperlyConfigured

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------

def _sanitize_subject_token(s: str) -> str:
    """Map an arbitrary string to a valid single NATS subject token.

    Replaces any character that is not ``[a-zA-Z0-9_-]`` with ``_``,
    strips leading/trailing underscores, and falls back to ``'default'``
    for empty results.

    Examples::

        _sanitize_subject_token("/")          == "default"
        _sanitize_subject_token("")           == "default"
        _sanitize_subject_token("my app/q")  == "my_app_q"
    """
    token = re.sub(r'[^a-zA-Z0-9_-]', '_', s)
    token = token.strip('_')
    return token or 'default'


# ---------------------------------------------------------------------------
# NatsBackend — abstract base: asyncio lifecycle + NATS client
# ---------------------------------------------------------------------------

class NatsBackend(BaseKeyValueStoreBackend):
    """Abstract base: owns asyncio lifecycle for NATS-backed backends.

    Construction never starts threads or opens connections.
    First operation that calls ``_ensure_connected()`` triggers lazy init.

    .. note::
        ``implements_incr = False`` for all subclasses.  The CAS-based
        ``_cas_incr`` primitive is tested in isolation, but full chord
        lifecycle (correct completion semantics, race-free counter reset)
        must be empirically validated with multiple workers before this is
        enabled.  Do **not** change this flag without that validation.
    """

    implements_incr = False  # do NOT change until chord lifecycle is validated

    def __init__(self, url=None, **kwargs):
        super().__init__(url=url, **kwargs)
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_thread: threading.Thread | None = None
        self._nc: Client | None = None
        self._js: JetStreamContext | None = None

    # ── Event loop lifecycle ───────────────────────────────────────────────

    def _ensure_loop(self):
        """Start the background event loop thread on first use (idempotent)."""
        if self._loop is None:
            self._loop = asyncio.new_event_loop()
            self._loop_thread = threading.Thread(
                target=self._loop.run_forever,
                daemon=True,
                name=f"celery-nats-backend-{id(self)}",
            )
            self._loop_thread.start()

    def _run(self, coro):
        """Dispatch *coro* to the owned loop and block for the result."""
        self._ensure_loop()
        if self._loop.is_closed():
            coro.close()
            raise RuntimeError("NATS event loop is closed")
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result()

    # ── Connection lifecycle ───────────────────────────────────────────────

    def _ensure_connected(self):
        """Ensure the NATS client and JetStream context are ready."""
        self._ensure_loop()
        if self._nc is None or self._nc.is_closed:
            self._run(self._connect_async())

    async def _connect_async(self):
        """Open ``_nc`` and acquire ``_js``.  Called via ``_ensure_connected()``."""
        opts = self.app.conf.result_backend_transport_options or {}
        servers = opts.get("servers") or [self.url or "nats://localhost:4222"]
        self._nc = await nats.connect(
            servers=servers,
            connect_timeout=opts.get("connect_timeout", 5),
            reconnect_time_wait=opts.get("reconnect_time_wait", 2),
            max_reconnect_attempts=opts.get("max_reconnect_attempts", 10),
            name=f"celery-backend-{id(self)}",
            error_cb=self._on_nats_error,
        )
        self._js = self._nc.jetstream()

    async def _on_nats_error(self, exc: Exception) -> None:
        logger.warning("NATS backend error: %s", exc)

    def cleanup(self):
        """Called by Celery app teardown.  Drain and close NATS connection."""
        if self._loop is None:
            return
        if self._nc is not None and not self._nc.is_closed:
            with contextlib.suppress(Exception):
                self._run(self._nc.drain())
        if not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if self._loop_thread is not None:
            self._loop_thread.join(timeout=5)
        if self._loop is not None and not self._loop.is_closed():
            self._loop.close()

    # ── CAS increment — shared by NatsKVBackend and NatsHybridBackend ─────

    async def _cas_incr(self, kv, key: str) -> int:
        """Compare-and-swap increment on *key* in KV bucket *kv*.

        Retries up to 32 times on concurrent write conflicts.
        Raises :exc:`celery.exceptions.BackendStoreError` after exhaustion.
        """
        for _ in range(32):
            try:
                entry = await kv.get(key)
                current = int(entry.value or 0)
                await kv.update(key, str(current + 1).encode(), entry.revision)
                return current + 1
            except nats.js.errors.KeyNotFoundError:
                try:
                    await kv.create(key, b"1")
                    return 1
                except nats.js.errors.KeyWrongLastSequenceError:
                    continue
            except nats.js.errors.KeyWrongLastSequenceError:
                continue
        raise BackendStoreError(f"incr({key!r}): too many CAS retries")

    # ── Helpers ───────────────────────────────────────────────────────────

    @staticmethod
    def _key_str(key) -> str:
        """Decode *key* to a NATS-safe string.

        Replaces ``/`` with ``.`` and spaces with ``_``.
        """
        if isinstance(key, bytes):
            key = key.decode()
        return key.replace('/', '.').replace(' ', '_')


# ---------------------------------------------------------------------------
# NatsKVBackend — JetStream Key-Value store
# ---------------------------------------------------------------------------

class NatsKVBackend(NatsBackend):
    """JetStream Key-Value result backend.

    Stores task results in a JetStream KV bucket with bucket-level TTL.
    Chord support uses polling fallback (``implements_incr = False``).
    """

    def _validate_storage_option(self):
        """Raise :exc:`ImproperlyConfigured` if ``storage`` is used with a scheme URL."""
        opts = self.app.conf.result_backend_transport_options or {}
        if 'storage' not in opts:
            return
        scheme = (self.url or '').split('://')[0]
        if scheme not in ('nats', ''):
            raise ImproperlyConfigured(
                f"result_backend_transport_options['storage'] is only valid with "
                f"the bare nats:// URL scheme.  The URL scheme {scheme!r} is "
                f"authoritative.  Remove 'storage' from "
                f"result_backend_transport_options."
            )

    def _ensure_connected(self):
        super()._ensure_connected()
        self._validate_storage_option()

    def _get_or_create_kv(self):
        """Return the KV handle, creating the bucket on first use."""
        self._ensure_connected()
        opts = self.app.conf.result_backend_transport_options or {}
        bucket = opts.get("bucket", "celery-results")
        ttl_secs = opts.get("ttl", self.app.conf.result_expires or 86400)
        try:
            return self._run(self._js.find_key_value(bucket))
        except nats.js.errors.NotFoundError:
            if not opts.get("create_missing", True):
                raise
            import datetime
            return self._run(self._js.create_key_value(
                nats.js.api.KeyValueConfig(
                    bucket=bucket,
                    history=1,
                    ttl=datetime.timedelta(seconds=ttl_secs),
                    replicas=opts.get("replicas", 1),
                    storage=nats.js.api.StorageType.FILE,
                )
            ))

    def get(self, key):
        kv = self._get_or_create_kv()
        try:
            entry = self._run(kv.get(self._key_str(key)))
            return entry.value
        except (nats.js.errors.KeyNotFoundError, nats.js.errors.NotFoundError):
            return None

    def mget(self, keys):
        async def _parallel_get(kv, key_strs):
            results = await asyncio.gather(
                *[kv.get(k) for k in key_strs],
                return_exceptions=True,
            )
            out = []
            for r in results:
                if isinstance(r, Exception):
                    out.append(None)
                else:
                    out.append(r.value)
            return out

        kv = self._get_or_create_kv()
        return self._run(_parallel_get(kv, [self._key_str(k) for k in keys]))

    def set(self, key, value):
        kv = self._get_or_create_kv()
        self._run(kv.put(self._key_str(key), value))

    def delete(self, key):
        kv = self._get_or_create_kv()
        try:
            self._run(kv.delete(self._key_str(key)))
        except (nats.js.errors.KeyNotFoundError, nats.js.errors.NotFoundError):
            pass

    def incr(self, key):
        kv = self._get_or_create_kv()
        return self._run(self._cas_incr(kv, self._key_str(key)))

    def expire(self, key, value):
        """No-op: KV TTL is bucket-level; per-key expiry is not supported."""
        logger.debug("NatsKVBackend.expire() is a no-op: KV TTL is bucket-level")


# ---------------------------------------------------------------------------
# Phase-3 backends — full implementations
# ---------------------------------------------------------------------------

class NatsObjectBackend(NatsBackend):
    """JetStream Object Store result backend.

    Stores task results as opaque blobs in a JetStream Object Store bucket.
    Optimized for large payloads.  Does not support ``incr`` (no chord support).
    """

    implements_incr = False

    def _get_or_create_obs(self):
        """Return the Object Store handle, creating the bucket on first use."""
        self._ensure_connected()
        opts = self.app.conf.result_backend_transport_options or {}
        bucket = opts.get("object_bucket", "celery-result-objects")
        ttl_secs = opts.get("ttl", self.app.conf.result_expires or 86400)
        try:
            return self._run(self._js.find_object_store(bucket))
        except (nats.js.errors.NotFoundError, AttributeError):
            import datetime
            return self._run(self._js.create_object_store(
                nats.js.api.ObjectStoreConfig(
                    bucket=bucket,
                    ttl=datetime.timedelta(seconds=ttl_secs),
                    replicas=opts.get("replicas", 1),
                    storage=nats.js.api.StorageType.FILE,
                )
            ))

    @staticmethod
    def _obj_name(key) -> str:
        return key.decode() if isinstance(key, bytes) else str(key)

    def get(self, key):
        obs = self._get_or_create_obs()
        try:
            result = self._run(obs.get(self._obj_name(key)))
            return result.data
        except Exception as exc:
            # Catch NotFoundError and any object-not-found variant.
            err_type = type(exc).__name__
            if 'NotFound' in err_type or 'not found' in str(exc).lower():
                return None
            raise

    def set(self, key, value):
        obs = self._get_or_create_obs()
        self._run(obs.put(
            nats.js.api.ObjectMeta(name=self._obj_name(key)),
            io.BytesIO(value),
        ))

    def delete(self, key):
        obs = self._get_or_create_obs()
        try:
            self._run(obs.delete(self._obj_name(key)))
        except Exception:
            pass

    def incr(self, key):
        raise NotImplementedError(
            "NatsObjectBackend does not support incr. "
            "Use NatsKVBackend or NatsHybridBackend for chord support."
        )

    def mget(self, keys):
        return [self.get(k) for k in keys]

    def expire(self, key, value):
        pass  # bucket-level TTL only; per-key expiry not supported


# Marker embedded in KV pointer values for large results in NatsHybridBackend.
LARGE_RESULT_POINTER_MARKER = "__celery_nats_result_ref__"


class NatsHybridBackend(NatsBackend):
    """Hybrid JetStream backend: KV for small results, Object Store for large.

    One NATS client, one JetStream context, two lazy storage handles.
    Results smaller than ``large_result_threshold`` bytes (default 900 000) are
    stored directly in the KV bucket.  Larger results are stored in the Object
    Store and a JSON pointer is written to the KV bucket so ``get()`` can locate
    them.
    """

    implements_incr = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._kv = None
        self._obs = None

    def _opts(self):
        return self.app.conf.result_backend_transport_options or {}

    @property
    def _threshold(self):
        return self._opts().get("large_result_threshold", 900_000)

    def _kv_handle(self):
        self._ensure_connected()
        if self._kv is None:
            import datetime
            opts = self._opts()
            bucket = opts.get("bucket", "celery-results")
            ttl_secs = opts.get("ttl", self.app.conf.result_expires or 86400)
            try:
                self._kv = self._run(self._js.find_key_value(bucket))
            except nats.js.errors.NotFoundError:
                self._kv = self._run(self._js.create_key_value(
                    nats.js.api.KeyValueConfig(
                        bucket=bucket,
                        history=1,
                        ttl=datetime.timedelta(seconds=ttl_secs),
                        replicas=opts.get("replicas", 1),
                        storage=nats.js.api.StorageType.FILE,
                    )
                ))
        return self._kv

    def _obs_handle(self):
        self._ensure_connected()
        if self._obs is None:
            import datetime
            opts = self._opts()
            bucket = opts.get("object_bucket", "celery-result-objects")
            ttl_secs = opts.get("ttl", self.app.conf.result_expires or 86400)
            try:
                self._obs = self._run(self._js.find_object_store(bucket))
            except (nats.js.errors.NotFoundError, AttributeError):
                self._obs = self._run(self._js.create_object_store(
                    nats.js.api.ObjectStoreConfig(
                        bucket=bucket,
                        ttl=datetime.timedelta(seconds=ttl_secs),
                        replicas=opts.get("replicas", 1),
                        storage=nats.js.api.StorageType.FILE,
                    )
                ))
        return self._obs

    def set(self, key, value):
        key_str = self._key_str(key)
        if len(value) < self._threshold:
            self._run(self._kv_handle().put(key_str, value))
        else:
            obj_name = NatsObjectBackend._obj_name(key)
            self._run(self._obs_handle().put(
                nats.js.api.ObjectMeta(name=obj_name),
                io.BytesIO(value),
            ))
            pointer = json.dumps({
                LARGE_RESULT_POINTER_MARKER: 1,
                "backend": "object",
                "name": obj_name,
                "size": len(value),
            }).encode()
            self._run(self._kv_handle().put(key_str, pointer))

    def get(self, key):
        try:
            entry = self._run(self._kv_handle().get(self._key_str(key)))
        except (nats.js.errors.KeyNotFoundError, nats.js.errors.NotFoundError):
            return None
        raw = entry.value
        marker = (b'{"' + LARGE_RESULT_POINTER_MARKER.encode())
        if raw and raw.lstrip().startswith(marker):
            result = self._run(self._obs_handle().get(NatsObjectBackend._obj_name(key)))
            return result.data
        return raw

    def delete(self, key):
        key_str = self._key_str(key)
        try:
            self._run(self._kv_handle().delete(key_str))
        except (nats.js.errors.KeyNotFoundError, nats.js.errors.NotFoundError):
            pass
        try:
            self._run(self._obs_handle().delete(NatsObjectBackend._obj_name(key)))
        except Exception:
            pass

    def mget(self, keys):
        return [self.get(k) for k in keys]

    def incr(self, key):
        kv = self._kv_handle()
        return self._run(self._cas_incr(kv, self._key_str(key)))

    def expire(self, key, value):
        pass  # bucket-level TTL only


class NatsRPCBackend(NatsBackend):
    """Ephemeral result delivery via Core NATS pub/sub.

    .. warning::
        **EXPERIMENTAL**.  Results are not persistent.  A subscription must be
        established **before** the task is dispatched (pre-dispatch subscribe →
        dispatch → receive result).  If the subscriber is absent when the worker
        publishes the result, the result is lost.

        See architecture doc Section 5.3 for the race-condition discussion.
    """

    implements_incr = False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._pending_subs: dict = {}

    def set(self, key, value):
        self._ensure_connected()
        subject = self._reply_subject(key)
        self._run(self._nc.publish(subject, value))

    def get(self, key):
        self._ensure_connected()
        subject = self._reply_subject(key)
        sub = self._pending_subs.get(subject)
        if sub is None:
            return None
        result_holder = []

        async def _recv():
            try:
                msg = await sub.next_msg(timeout=self._timeout)
                result_holder.append(msg.data)
            except asyncio.TimeoutError:
                pass

        self._run(_recv())
        return result_holder[0] if result_holder else None

    def delete(self, key):
        pass  # ephemeral; nothing to delete

    def mget(self, keys):
        return [self.get(k) for k in keys]

    def incr(self, key):
        raise NotImplementedError("NatsRPCBackend does not support incr.")

    def expire(self, key, value):
        pass  # ephemeral; TTL not applicable

    @property
    def _timeout(self):
        opts = self.app.conf.result_backend_transport_options or {}
        return opts.get("rpc_timeout", 5.0)

    @staticmethod
    def _reply_subject(key) -> str:
        s = key.decode() if isinstance(key, bytes) else key
        return f"celery.rpc.result.{_sanitize_subject_token(s)}"
