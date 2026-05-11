.. _broker-nats:

============
 Using NATS
============

.. contents::
    :local:
    :depth: 2

.. versionadded:: 5.5

`NATS`_ is a high-performance, cloud-native messaging system with a built-in
persistence layer called **JetStream**.  Celery supports NATS as both a **message
broker** (via Kombu's NATS transport) and a **result backend** (via several
JetStream-based storage backends).

.. _NATS: https://nats.io/


.. _nats-installation:

Installation
============

Install Celery with the NATS extra to pull in `nats-py`_ (the official
asynchronous Python client):

.. code-block:: console

    $ pip install "celery[nats]"

A running NATS server with **JetStream enabled** is required:

.. code-block:: console

    $ nats-server -js

For production deployments see the `NATS JetStream deployment guide`_.

.. _nats-py: https://github.com/nats-io/nats.py
.. _NATS JetStream deployment guide: https://docs.nats.io/running-a-nats-service/configuration/jetstream


.. _nats-quickstart:

Quick-Start
===========

The minimal configuration uses NATS both as broker and result backend:

.. code-block:: python

    app.conf.broker_url = 'nats://localhost:4222'
    app.conf.result_backend = 'nats://localhost:4222'

Or via environment variables:

.. code-block:: console

    $ export CELERY_BROKER_URL=nats://localhost:4222
    $ export CELERY_RESULT_BACKEND=nats://localhost:4222

With authentication:

.. code-block:: python

    app.conf.broker_url = 'nats://user:password@localhost:4222'

With TLS (pass extra connect options via ``broker_transport_options``):

.. code-block:: python

    import ssl

    app.conf.broker_url = 'nats://localhost:4222'
    app.conf.broker_transport_options = {
        'tls': ssl.create_default_context(),
    }


.. _nats-transport-modes:

Transport Modes
===============

The NATS transport ships two channel implementations selected by the URL
scheme:

.. list-table::
   :header-rows: 1
   :widths: 22 20 20 20 18

   * - Scheme
     - Delivery
     - Persistence
     - Broadcast
     - Use when
   * - ``nats://`` *(default)*
     - At-least-once
     - Durable streams
     - Yes (fanout)
     - Production: tasks, chords, broadcast
   * - ``nats+core://``
     - At-most-once
     - None (ephemeral)
     - Yes (pub/sub)
     - Low-latency fire-and-forget; monitoring probes

**JetStream** (``nats://``)
    Each Celery queue is backed by a durable JetStream stream and a push
    consumer.  Messages are acknowledged by the worker after the task
    completes.  Unacknowledged messages are redelivered according to the
    consumer configuration.  This is the recommended mode for production.

**Core NATS** (``nats+core://``)
    Plain pub/sub with no persistence.  If no subscriber is connected when
    a message is published, the message is silently dropped.  Suitable for
    at-most-once workloads (e.g., monitoring heartbeats, short-lived agents)
    where low latency matters more than durability.

.. code-block:: python

    # JetStream broker (default, recommended)
    app.conf.broker_url = 'nats://localhost:4222'

    # Core NATS broker (at-most-once)
    app.conf.broker_url = 'nats+core://localhost:4222'


.. _nats-broker-configuration:

Broker Configuration
====================

All NATS-specific broker options are set via :setting:`broker_transport_options`.


.. _nats-broker-connection:

Connection Options
------------------

.. code-block:: python

    app.conf.broker_transport_options = {
        # Seconds to wait for the initial NATS connection. Default: 5.
        'connection_wait_time_seconds': 5,
        # Seconds to wait for a message before returning Empty. Default: 5.
        'wait_time_seconds': 5,
    }

Increase ``wait_time_seconds`` on low-throughput queues to reduce CPU
spin.  Decrease it for interactive / low-latency workloads.


.. _nats-broker-streams:

Stream and Consumer Options
----------------------------

JetStream streams and consumers are created automatically when a queue is
first used.  Override their configuration via the ``stream_config`` and
``consumer_config`` dictionaries.  Values must match the field names of the
`nats-py StreamConfig`_ and `ConsumerConfig`_ objects respectively.

.. _nats-py StreamConfig: https://nats-io.github.io/nats.py/
.. _ConsumerConfig: https://nats-io.github.io/nats.py/

.. code-block:: python

    from nats.js.api import StorageType, RetentionPolicy

    app.conf.broker_transport_options = {
        # Store messages in RAM instead of on disk (useful for testing).
        'stream_config': {
            'storage': StorageType.MEMORY,
        },
        # Maximum redelivery attempts before a message is forwarded to the
        # dead-letter stream.  Default: unlimited (-1).
        'consumer_config': {
            'max_deliver': 5,
        },
    }

Recommended production defaults:

.. code-block:: python

    app.conf.broker_transport_options = {
        'stream_config': {
            'storage': StorageType.FILE,          # durable on-disk storage
            'retention': RetentionPolicy.WORK_QUEUE,  # delete on ack
        },
        'consumer_config': {
            'max_deliver': 3,                     # give up after 3 attempts
        },
    }


.. _nats-broker-naming:

Stream and Consumer Naming
--------------------------

By default, a queue named ``tasks`` maps to a stream named ``STREAM_tasks``
and a consumer named ``CONSUMER_tasks``.  Customise the prefix to avoid
collisions in shared clusters:

.. code-block:: python

    app.conf.broker_transport_options = {
        'stream_name_prefix': 'myapp_',     # → stream  myapp_tasks
        'consumer_name_prefix': 'myapp_',   # → consumer myapp_tasks
    }


.. _nats-message-encoding:

Message Encoding
================

.. _nats-encoding-default:

Default Mode (Kombu Envelope)
------------------------------

By default the full Kombu JSON envelope (body, content-type, properties,
delivery-info) is serialised as the NATS message body.  This is the most
compatible mode and requires no additional configuration.

.. code-block:: python

    # No special settings required — this is the default.
    app.conf.task_serializer = 'json'
    app.conf.result_serializer = 'json'
    app.conf.accept_content = ['json']


.. _nats-encoding-raw:

Raw-Body Mode (``nats_raw_body``)
----------------------------------

When ``nats_raw_body=True``, the serialised task payload is published as the
NATS message body with no Kombu wrapper.  Kombu metadata (content-type,
properties, delivery-info) is moved to NATS message headers using a
configurable prefix.  This makes it easier to consume messages with non-Kombu
clients (e.g., nats CLI, Go services).

.. code-block:: python

    app.conf.broker_transport_options = {
        'nats_raw_body': True,

        # Header prefix for Kombu metadata. Default: 'Kombu-'.
        # Must NOT start with 'Nats-' (reserved by the NATS protocol).
        'nats_metadata_header_prefix': 'Kombu-',

        # Override individual header name suffixes (optional).
        'nats_metadata_header_names': {
            'content_type':     'Content-Type',
            'content_encoding': 'Content-Encoding',
            'headers':          'Headers',
            'properties':       'Properties',
            'delivery_info':    'Delivery-Info',
        },
    }

In raw-body mode Celery still uses its standard serializer chain
(:setting:`task_serializer`).  ``nats_raw_body`` only controls how the already-
serialised payload and metadata are packaged into the NATS message, not which
serializer is used.

.. note::

    Consumers transparently detect both formats by inspecting headers — no
    per-consumer setting is required when mixing producers with and without
    ``nats_raw_body=True``.


.. _nats-delivery-guarantees:

Delivery Guarantees
===================

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Guarantee
     - Behaviour with NATS JetStream
   * - **At-least-once delivery**
     - Tasks are redelivered until the worker sends an explicit ``ack``.
       Default: enabled.  Control redelivery attempts via
       ``consumer_config['max_deliver']``.
   * - **Acknowledgement on success**
     - The worker acks the JetStream message after the task function returns
       (or after all retries are exhausted).  Set
       :setting:`task_acks_late` ``= True`` to defer the ack until after the
       result is stored (recommended for idempotent tasks).
   * - **Negative acknowledgement**
     - On worker crash or unhandled exception the JetStream message is ``nak``-ed,
       triggering redelivery.  Use ``term`` to permanently discard a message
       without redelivery (i.e., ``raise Ignore()`` in a Celery task).
   * - **Message TTL**
     - Per-message expiry is supported via the Kombu ``expiration`` property
       (in milliseconds).  The transport maps this to the ``Nats-TTL`` JetStream
       header.
   * - **Core NATS (at-most-once)**
     - No persistence, no redelivery.  ``basic_ack``/``basic_nack`` are no-ops.

**Recommended settings for reliable task delivery:**

.. code-block:: python

    # Defer ack until after result is stored.
    app.conf.task_acks_late = True

    # Reject and requeue the task on worker death mid-execution.
    app.conf.task_reject_on_worker_lost = True

    # Limit redelivery attempts to avoid poison-message loops.
    app.conf.broker_transport_options = {
        'consumer_config': {'max_deliver': 3},
    }


.. _nats-result-backends:

Result Backends
===============

Celery ships four NATS result backends.  Choose based on payload size and
chord requirements:

.. list-table::
   :header-rows: 1
   :widths: 22 20 20 20 18

   * - Backend
     - URL scheme
     - Storage
     - Chord support
     - Best for
   * - ``NatsKVBackend``
     - ``nats://`` or ``nats+kv://``
     - JetStream KV
     - Polling fallback
     - General-purpose (recommended default)
   * - ``NatsObjectBackend``
     - ``nats+object://``
     - JetStream Object Store
     - No
     - Large blobs (> 1 MB)
   * - ``NatsHybridBackend``
     - ``nats+hybrid://``
     - KV + Object Store
     - Polling fallback
     - Mixed small/large results
   * - ``NatsRPCBackend``
     - ``nats+rpc://``
     - None (ephemeral)
     - No
     - Experimental; low-latency ephemeral

.. _nats-kv-backend:

NatsKVBackend (recommended)
----------------------------

Stores results in a JetStream **Key-Value** bucket.  This is the default
backend when using the ``nats://`` scheme.

.. code-block:: python

    app.conf.result_backend = 'nats://localhost:4222'

    # Optional tuning:
    app.conf.result_backend_transport_options = {
        # KV bucket name. Default: 'celery-results'.
        'bucket': 'celery-results',

        # Result TTL in seconds. Defaults to result_expires (86400 s = 1 day).
        'ttl': 86400,

        # JetStream stream replication factor. Default: 1 (single node).
        'replicas': 1,

        # Create the bucket automatically if it does not exist. Default: True.
        'create_missing': True,
    }

.. note::

    KV TTL is **bucket-level**: all results in the bucket share the same
    expiry window.  Per-key expiry is not supported by NATS JetStream KV.


.. _nats-object-backend:

NatsObjectBackend
-----------------

Stores results as binary blobs in a JetStream **Object Store** bucket.
Suitable for payloads larger than 1 MB where KV size limits would be hit.

.. code-block:: python

    from celery.app.backends import by_name

    app.conf.result_backend = by_name('nats+object')[0]

    # Or configure explicitly:
    app.conf.result_backend = 'nats+object://localhost:4222'

    app.conf.result_backend_transport_options = {
        # Object Store bucket name. Default: 'celery-result-objects'.
        'object_bucket': 'celery-result-objects',
        'ttl': 86400,
        'replicas': 1,
    }

.. warning::

    ``NatsObjectBackend`` does **not** support chord completion counters
    (``incr``).  Use ``NatsKVBackend`` or ``NatsHybridBackend`` when chords
    are required.


.. _nats-hybrid-backend:

NatsHybridBackend
-----------------

Automatically routes results to KV (small payloads) or Object Store (large
payloads) based on a configurable byte threshold.  Useful when most results
are small but occasional tasks return large blobs.

.. code-block:: python

    app.conf.result_backend = 'nats+hybrid://localhost:4222'

    app.conf.result_backend_transport_options = {
        'bucket':               'celery-results',        # KV bucket
        'object_bucket':        'celery-result-objects', # Object Store bucket
        'ttl':                   86400,
        'replicas':              1,

        # Results >= this many bytes are stored in Object Store.
        # Default: 900_000 (≈ 880 KB).
        'large_result_threshold': 900_000,
    }


.. _nats-rpc-backend:

NatsRPCBackend
--------------

.. warning::

    **Experimental.**  Results are published over Core NATS (no persistence).
    If the caller is not subscribed when the worker publishes the result, the
    result is permanently lost.  Do **not** use this in production.

.. code-block:: python

    app.conf.result_backend = 'nats+rpc://localhost:4222'


.. _nats-backend-connection:

Backend Connection Options
--------------------------

All backends accept the following options in
:setting:`result_backend_transport_options`:

.. code-block:: python

    app.conf.result_backend_transport_options = {
        # List of NATS server URLs for clustering / failover.
        'servers': ['nats://node1:4222', 'nats://node2:4222'],

        # Initial connection timeout in seconds. Default: 5.
        'connect_timeout': 5,

        # Seconds between reconnect attempts. Default: 2.
        'reconnect_time_wait': 2,

        # Maximum reconnect attempts before giving up. Default: 10.
        'max_reconnect_attempts': 10,
    }


.. _nats-broadcast:

Broadcast and Remote Control
=============================

Celery's remote control commands (``inspect``, ``control``) use a **fanout**
exchange backed by the pidbox mechanism.  With the NATS JetStream transport,
broadcast is implemented via **Core NATS pub/sub** (no queue group) so that
every connected worker receives each control message independently.

Standard remote-control commands work out of the box:

.. code-block:: console

    # Ping all workers — all workers must respond.
    $ celery -A myapp inspect ping

    # Revoke a task on all workers.
    $ celery -A myapp control revoke <task-id>

    # Watch live events from all workers.
    $ celery -A myapp events --dump

.. note::

    The NATS transport sets ``supports_fanout = True`` on JetStream channels.
    Queues bound to fanout exchanges (e.g., pidbox) subscribe individually via
    Core NATS, **without** a queue group, ensuring every worker receives every
    broadcast.  Regular task queues continue to use JetStream work-queue
    semantics (each message delivered to exactly one worker).


.. _nats-monitoring:

Monitoring
==========

Use the NATS CLI or the NATS monitoring HTTP endpoint alongside standard
Celery monitoring tools:

.. code-block:: console

    # NATS CLI — list streams created by Celery.
    $ nats stream ls

    # NATS CLI — inspect stream details.
    $ nats stream info STREAM_celery

    # NATS built-in monitoring (enable with --http_port).
    $ curl http://localhost:8222/jsz

For real-time Celery monitoring use `Flower`_:

.. code-block:: console

    $ pip install flower
    $ celery -A myapp flower --broker=nats://localhost:4222

.. _Flower: https://flower.readthedocs.io/


.. _nats-caveats:

Caveats and Known Limitations
==============================

Chord support
    ``implements_incr = False`` for all NATS backends.  Chords fall back to
    Celery's polling mechanism.  The CAS-based increment primitive is
    implemented but disabled until race-free counter reset with multiple workers
    is empirically validated.

Per-key TTL
    NATS JetStream KV and Object Store do not support per-key TTL — only
    bucket-level TTL.  Set :setting:`result_expires` to control how long
    results are retained.

Core NATS at-most-once
    The ``nats+core://`` broker scheme provides **no persistence**.  A message
    published when no workers are connected is silently dropped.  Do not use
    it for critical task queues.

NatsRPCBackend ephemerality
    ``NatsRPCBackend`` requires the result subscriber to be active before the
    task is dispatched.  Any result published while the subscriber is absent is
    permanently lost.

Serializer compatibility
    Use ``json`` (the default) for cross-language compatibility.  ``pickle``
    is supported but disabling the ``accept_content`` guard opens a remote code
    execution risk — see :ref:`guide-security`.

Single asyncio loop per channel
    Each Kombu channel owns a background asyncio thread.  Creating a large
    number of channels (e.g., one per request in a web framework) will
    consume significant threads.  Use a :ref:`connection pool <pools>` or a
    single shared connection where possible.
