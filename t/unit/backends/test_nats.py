"""Unit tests for NATS result backends.

No live NATS server required — all external calls are mocked.
"""
import asyncio
import io
import json
import threading
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

nats_module = pytest.importorskip('nats')

from celery.app.backends import BACKEND_ALIASES, by_name, by_url
from celery.backends.nats import (
    LARGE_RESULT_POINTER_MARKER,
    NatsBackend,
    NatsHybridBackend,
    NatsKVBackend,
    NatsObjectBackend,
    NatsRPCBackend,
    _sanitize_subject_token,
)
from celery.exceptions import BackendStoreError, ImproperlyConfigured


# ---------------------------------------------------------------------------
# Helpers / fixtures
# ---------------------------------------------------------------------------

def _make_kv_entry(value: bytes, revision: int = 1) -> MagicMock:
    entry = MagicMock()
    entry.value = value
    entry.revision = revision
    return entry


@pytest.fixture()
def app(celery_app):
    celery_app.conf.result_backend_transport_options = {}
    celery_app.conf.result_expires = 86400
    return celery_app


@pytest.fixture()
def base_backend(app):
    """Fresh NatsBackend with nothing started."""
    backend = NatsBackend(app=app)
    yield backend
    backend.cleanup()


@pytest.fixture()
def connected_kv_backend(app):
    """NatsKVBackend with fake loop + mock nc/js injected."""
    backend = NatsKVBackend(app=app)
    backend._ensure_loop()
    mock_nc = MagicMock()
    mock_nc.is_closed = False
    mock_js = MagicMock()
    backend._nc = mock_nc
    backend._js = mock_js
    yield backend
    backend.cleanup()


@pytest.fixture()
def mock_kv():
    kv = MagicMock()
    kv.get = AsyncMock()
    kv.put = AsyncMock()
    kv.delete = AsyncMock()
    kv.create = AsyncMock()
    kv.update = AsyncMock()
    return kv


# ---------------------------------------------------------------------------
# class test_NatsBackend
# ---------------------------------------------------------------------------

class test_NatsBackend:

    def test_init_all_none(self, app):
        backend = NatsBackend(app=app)
        assert backend._loop is None
        assert backend._loop_thread is None
        assert backend._nc is None
        assert backend._js is None

    def test_ensure_loop_starts_thread(self, base_backend):
        assert base_backend._loop is None
        base_backend._ensure_loop()
        loop1 = base_backend._loop
        thread1 = base_backend._loop_thread
        assert loop1 is not None
        assert isinstance(thread1, threading.Thread)
        assert thread1.is_alive()
        # idempotent — second call must not start a new thread
        base_backend._ensure_loop()
        assert base_backend._loop is loop1
        assert base_backend._loop_thread is thread1

    def test_ensure_connected_calls_connect_when_nc_none(self, base_backend):
        base_backend._ensure_loop()
        with patch.object(base_backend, '_connect_async', new_callable=AsyncMock) as mock_connect:
            base_backend._ensure_connected()
        mock_connect.assert_called_once()

    def test_ensure_connected_calls_connect_when_closed(self, base_backend):
        base_backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = True
        base_backend._nc = mock_nc
        with patch.object(base_backend, '_connect_async', new_callable=AsyncMock) as mock_connect:
            base_backend._ensure_connected()
        mock_connect.assert_called_once()

    def test_ensure_connected_skips_connect_when_already_open(self, base_backend):
        base_backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = False
        base_backend._nc = mock_nc
        with patch.object(base_backend, '_connect_async', new_callable=AsyncMock) as mock_connect:
            base_backend._ensure_connected()
        mock_connect.assert_not_called()

    def test_cleanup_noop_when_never_started(self, base_backend):
        # Should not raise.
        base_backend.cleanup()

    def test_run_raises_when_loop_closed(self, base_backend):
        base_backend._ensure_loop()
        base_backend._loop.call_soon_threadsafe(base_backend._loop.stop)
        base_backend._loop_thread.join(timeout=3)
        base_backend._loop.close()

        async def _noop():
            return 42

        with pytest.raises(RuntimeError, match="closed"):
            base_backend._run(_noop())

    def test_key_str_replaces_slash(self, base_backend):
        assert base_backend._key_str(b"celery/task/meta") == "celery.task.meta"

    def test_key_str_replaces_space(self, base_backend):
        assert base_backend._key_str(b"key with space") == "key_with_space"

    def test_key_str_accepts_str(self, base_backend):
        assert base_backend._key_str("already/str") == "already.str"


# ---------------------------------------------------------------------------
# class test_NatsKVBackend
# ---------------------------------------------------------------------------

class test_NatsKVBackend:

    def test_get_returns_value(self, connected_kv_backend, mock_kv):
        mock_kv.get.return_value = _make_kv_entry(b"result-data")
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.get(b"mykey")
        assert result == b"result-data"

    def test_get_returns_none_on_missing(self, connected_kv_backend, mock_kv):
        mock_kv.get.side_effect = nats_module.js.errors.KeyNotFoundError
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.get(b"missing")
        assert result is None

    def test_set_calls_put(self, connected_kv_backend, mock_kv):
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            connected_kv_backend.set(b"k", b"v")
        mock_kv.put.assert_called_once_with("k", b"v")

    def test_delete_suppresses_not_found(self, connected_kv_backend, mock_kv):
        mock_kv.delete.side_effect = nats_module.js.errors.KeyNotFoundError
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            connected_kv_backend.delete(b"gone")
        # No exception raised.

    def test_mget_parallel(self, connected_kv_backend, mock_kv):
        entries = [_make_kv_entry(b"v1"), _make_kv_entry(b"v2"), _make_kv_entry(b"v3")]

        async def _side_effect(k):
            idx = ["k1", "k2", "k3"].index(k)
            return entries[idx]

        mock_kv.get.side_effect = _side_effect
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.mget([b"k1", b"k2", b"k3"])
        assert result == [b"v1", b"v2", b"v3"]

    def test_mget_returns_none_for_missing(self, connected_kv_backend, mock_kv):
        mock_kv.get.side_effect = nats_module.js.errors.KeyNotFoundError
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.mget([b"missing1", b"missing2"])
        assert result == [None, None]

    def test_incr_new_key(self, connected_kv_backend, mock_kv):
        mock_kv.get.side_effect = nats_module.js.errors.KeyNotFoundError
        mock_kv.create.return_value = 1
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.incr(b"counter")
        assert result == 1

    def test_incr_existing_key(self, connected_kv_backend, mock_kv):
        mock_kv.get.return_value = _make_kv_entry(b"5", revision=3)
        mock_kv.update.return_value = 4  # new revision
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.incr(b"counter")
        assert result == 6
        mock_kv.update.assert_called_once_with("counter", b"6", 3)

    def test_cas_incr_retries_on_conflict(self, connected_kv_backend, mock_kv):
        """KeyWrongLastSequenceError on first two updates, success on third."""
        call_count = [0]
        entries = [_make_kv_entry(b"7", revision=i) for i in range(10)]

        async def _get(k):
            idx = call_count[0]
            return entries[idx]

        async def _update(k, v, rev):
            call_count[0] += 1
            if call_count[0] < 3:
                raise nats_module.js.errors.KeyWrongLastSequenceError
            return call_count[0]

        mock_kv.get.side_effect = _get
        mock_kv.update.side_effect = _update
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            result = connected_kv_backend.incr(b"counter")
        assert result == 8

    def test_cas_incr_raises_after_max_retries(self, connected_kv_backend, mock_kv):
        mock_kv.get.return_value = _make_kv_entry(b"0", revision=1)
        mock_kv.update.side_effect = nats_module.js.errors.KeyWrongLastSequenceError
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            with pytest.raises(BackendStoreError):
                connected_kv_backend.incr(b"hot-key")

    def test_expire_is_noop(self, connected_kv_backend, mock_kv):
        with patch.object(connected_kv_backend, '_get_or_create_kv', return_value=mock_kv):
            connected_kv_backend.expire(b"k", 60)
        mock_kv.put.assert_not_called()
        mock_kv.delete.assert_not_called()

    def test_validate_storage_option_raises_for_scheme_mismatch(self, app):
        app.conf.result_backend = "nats+object://localhost"
        app.conf.result_backend_transport_options = {"storage": "kv"}
        backend = NatsKVBackend(url="nats+object://localhost", app=app)
        backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = False
        backend._nc = mock_nc
        backend._js = MagicMock()
        try:
            with pytest.raises(ImproperlyConfigured, match="storage"):
                backend._validate_storage_option()
        finally:
            backend.cleanup()


# ---------------------------------------------------------------------------
# class test_backend_aliases
# ---------------------------------------------------------------------------

class test_backend_aliases:

    def test_nats_alias_present(self):
        assert 'nats' in BACKEND_ALIASES
        assert BACKEND_ALIASES['nats'] == 'celery.backends.nats:NatsKVBackend'

    def test_nats_kv_alias_present(self):
        assert 'nats+kv' in BACKEND_ALIASES
        assert BACKEND_ALIASES['nats+kv'] == 'celery.backends.nats:NatsKVBackend'

    def test_nats_object_alias_present(self):
        assert 'nats+object' in BACKEND_ALIASES
        assert BACKEND_ALIASES['nats+object'] == 'celery.backends.nats:NatsObjectBackend'

    def test_nats_hybrid_alias_present(self):
        assert 'nats+hybrid' in BACKEND_ALIASES
        assert BACKEND_ALIASES['nats+hybrid'] == 'celery.backends.nats:NatsHybridBackend'

    def test_nats_rpc_alias_present(self):
        assert 'nats+rpc' in BACKEND_ALIASES
        assert BACKEND_ALIASES['nats+rpc'] == 'celery.backends.nats:NatsRPCBackend'

    def test_nats_jetstream_not_present(self):
        assert 'nats+jetstream' not in BACKEND_ALIASES

    def test_by_url_nats_returns_kv_backend(self, app):
        cls, _ = by_url("nats://localhost", loader=app.loader)
        assert cls is NatsKVBackend

    def test_by_url_nats_kv_returns_kv_backend(self, app):
        # by_url splits nats+kv://... at '+' and looks up 'nats', which is NatsKVBackend
        cls, _ = by_url("nats+kv://localhost", loader=app.loader)
        assert cls is NatsKVBackend

    def test_by_name_nats_object_returns_object_backend(self, app):
        # nats+object must be used as a bare alias name (not a URL) because
        # celery's by_url() splits on '+' and would look up only 'nats'.
        cls = by_name("nats+object", loader=app.loader)
        assert cls is NatsObjectBackend

    def test_by_name_nats_hybrid_returns_hybrid_backend(self, app):
        cls = by_name("nats+hybrid", loader=app.loader)
        assert cls is NatsHybridBackend

    def test_by_name_nats_rpc_returns_rpc_backend(self, app):
        cls = by_name("nats+rpc", loader=app.loader)
        assert cls is NatsRPCBackend


# ---------------------------------------------------------------------------
# class test_NatsObjectBackend
# ---------------------------------------------------------------------------

class test_NatsObjectBackend:

    @pytest.fixture()
    def obs_backend(self, app):
        backend = NatsObjectBackend(app=app)
        backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = False
        backend._nc = mock_nc
        backend._js = MagicMock()
        yield backend
        backend.cleanup()

    @pytest.fixture()
    def mock_obs(self):
        obs = MagicMock()
        obs.get = AsyncMock()
        obs.put = AsyncMock()
        obs.delete = AsyncMock()
        return obs

    def test_get_returns_data(self, obs_backend, mock_obs):
        entry = MagicMock()
        entry.data = b"blob-data"
        mock_obs.get.return_value = entry
        with patch.object(obs_backend, '_get_or_create_obs', return_value=mock_obs):
            result = obs_backend.get(b"myobj")
        assert result == b"blob-data"

    def test_get_returns_none_on_not_found(self, obs_backend, mock_obs):
        mock_obs.get.side_effect = nats_module.js.errors.NotFoundError
        with patch.object(obs_backend, '_get_or_create_obs', return_value=mock_obs):
            result = obs_backend.get(b"gone")
        assert result is None

    def test_set_calls_put(self, obs_backend, mock_obs):
        with patch.object(obs_backend, '_get_or_create_obs', return_value=mock_obs):
            obs_backend.set(b"k", b"some large blob")
        mock_obs.put.assert_called_once()
        call_args = mock_obs.put.call_args[0]
        assert isinstance(call_args[1], io.BytesIO)

    def test_delete_suppresses_errors(self, obs_backend, mock_obs):
        mock_obs.delete.side_effect = Exception("not found")
        with patch.object(obs_backend, '_get_or_create_obs', return_value=mock_obs):
            obs_backend.delete(b"gone")

    def test_incr_raises_not_implemented(self, obs_backend):
        with pytest.raises(NotImplementedError):
            obs_backend.incr(b"counter")

    def test_mget_returns_list(self, obs_backend, mock_obs):
        entries = {b"k1": b"v1", b"k2": b"v2"}
        e1 = MagicMock(); e1.data = b"v1"
        e2 = MagicMock(); e2.data = b"v2"
        mock_obs.get.side_effect = [e1, e2]
        with patch.object(obs_backend, '_get_or_create_obs', return_value=mock_obs):
            result = obs_backend.mget([b"k1", b"k2"])
        assert result == [b"v1", b"v2"]


# ---------------------------------------------------------------------------
# class test_NatsHybridBackend
# ---------------------------------------------------------------------------

class test_NatsHybridBackend:

    @pytest.fixture()
    def hybrid_backend(self, app):
        backend = NatsHybridBackend(app=app)
        backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = False
        backend._nc = mock_nc
        backend._js = MagicMock()
        yield backend
        backend.cleanup()

    @pytest.fixture()
    def mock_kv(self):
        kv = MagicMock()
        kv.get = AsyncMock()
        kv.put = AsyncMock()
        kv.delete = AsyncMock()
        kv.create = AsyncMock()
        kv.update = AsyncMock()
        return kv

    @pytest.fixture()
    def mock_obs(self):
        obs = MagicMock()
        obs.get = AsyncMock()
        obs.put = AsyncMock()
        obs.delete = AsyncMock()
        return obs

    def test_small_result_stored_in_kv(self, hybrid_backend, mock_kv, mock_obs):
        small_value = b"small" * 10
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv), \
             patch.object(hybrid_backend, '_obs_handle', return_value=mock_obs):
            hybrid_backend.set(b"k", small_value)
        mock_kv.put.assert_called_once_with("k", small_value)
        mock_obs.put.assert_not_called()

    def test_large_result_stored_in_object_store_with_pointer(self, hybrid_backend, mock_kv, mock_obs, app):
        app.conf.result_backend_transport_options = {"large_result_threshold": 10}
        large_value = b"x" * 20
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv), \
             patch.object(hybrid_backend, '_obs_handle', return_value=mock_obs):
            hybrid_backend.set(b"bigkey", large_value)
        mock_obs.put.assert_called_once()
        # KV put should have been called with a pointer JSON
        mock_kv.put.assert_called_once()
        pointer_bytes = mock_kv.put.call_args[0][1]
        pointer = json.loads(pointer_bytes)
        assert LARGE_RESULT_POINTER_MARKER in pointer

    def test_get_small_returns_kv_value(self, hybrid_backend, mock_kv):
        mock_kv.get.return_value = _make_kv_entry(b"direct-value")
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv):
            result = hybrid_backend.get(b"k")
        assert result == b"direct-value"

    def test_get_large_follows_pointer(self, hybrid_backend, mock_kv, mock_obs):
        pointer = json.dumps({
            LARGE_RESULT_POINTER_MARKER: 1,
            "backend": "object",
            "name": "bigkey",
            "size": 50000,
        }).encode()
        mock_kv.get.return_value = _make_kv_entry(pointer)
        obj_result = MagicMock()
        obj_result.data = b"big-blob"
        mock_obs.get.return_value = obj_result
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv), \
             patch.object(hybrid_backend, '_obs_handle', return_value=mock_obs):
            result = hybrid_backend.get(b"bigkey")
        assert result == b"big-blob"

    def test_get_missing_returns_none(self, hybrid_backend, mock_kv):
        mock_kv.get.side_effect = nats_module.js.errors.KeyNotFoundError
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv):
            result = hybrid_backend.get(b"gone")
        assert result is None

    def test_incr_uses_kv_cas(self, hybrid_backend, mock_kv):
        mock_kv.get.return_value = _make_kv_entry(b"3", revision=2)
        mock_kv.update.return_value = 3
        with patch.object(hybrid_backend, '_kv_handle', return_value=mock_kv):
            result = hybrid_backend.incr(b"counter")
        assert result == 4


# ---------------------------------------------------------------------------
# class test_NatsRPCBackend
# ---------------------------------------------------------------------------

class test_NatsRPCBackend:

    @pytest.fixture()
    def rpc_backend(self, app):
        backend = NatsRPCBackend(app=app)
        backend._ensure_loop()
        mock_nc = MagicMock()
        mock_nc.is_closed = False
        mock_nc.publish = AsyncMock()
        backend._nc = mock_nc
        backend._js = MagicMock()
        yield backend
        backend.cleanup()

    def test_set_publishes_to_subject(self, rpc_backend):
        with patch.object(rpc_backend, '_ensure_connected'):
            rpc_backend.set(b"task-id-abc", b"result-bytes")
        rpc_backend._nc.publish.assert_called_once_with(
            "celery.rpc.result.task-id-abc", b"result-bytes"
        )

    def test_get_no_pending_sub_returns_none(self, rpc_backend):
        with patch.object(rpc_backend, '_ensure_connected'):
            result = rpc_backend.get(b"task-id-xyz")
        assert result is None

    def test_incr_raises(self, rpc_backend):
        with pytest.raises(NotImplementedError):
            rpc_backend.incr(b"counter")

    def test_delete_is_noop(self, rpc_backend):
        rpc_backend.delete(b"k")  # must not raise

    def test_expire_is_noop(self, rpc_backend):
        rpc_backend.expire(b"k", 60)  # must not raise


# ---------------------------------------------------------------------------
# class test_sanitize_subject_token
# ---------------------------------------------------------------------------

class test_sanitize_subject_token:

    def test_slash_becomes_default(self):
        assert _sanitize_subject_token("/") == "default"

    def test_empty_becomes_default(self):
        assert _sanitize_subject_token("") == "default"

    def test_spaces_replaced(self):
        assert _sanitize_subject_token("my app/q") == "my_app_q"

    def test_alphanumeric_unchanged(self):
        assert _sanitize_subject_token("task-result-123") == "task-result-123"

    def test_leading_trailing_underscores_stripped(self):
        result = _sanitize_subject_token("  hello  ")
        assert not result.startswith("_")
        assert not result.endswith("_")
