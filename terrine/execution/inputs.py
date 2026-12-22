"""Native execution authority, exact input bindings, and owned leases."""

from __future__ import annotations

import contextlib
import hashlib
import itertools
import json
import logging
import threading
import uuid
import weakref
from collections.abc import Callable, Generator, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, Protocol

import ibis
import pyarrow as pa

from terrine.backends.capabilities import _SNAPSHOT_UNAVAILABLE
from terrine.backends.registry import Engine
from terrine.data import Budget, ExecutionSnapshot
from terrine.errors import RefusalSpec, TerrineError
from terrine.execution import _native
from terrine.execution._metadata import invalidate_metadata, metadata_fact, metadata_operation
from terrine.semantic.io import catalog_payload
from terrine.semantic.models import Catalog, RelationSpec, TableRef
from terrine.semantic.sql import admit_read_query

__all__ = [
    "PhysicalRelationId",
    "RelationHandle",
    "VerifiedInputBinding",
    "PublishedInputs",
    "required_relations",
    "verify_immutable_inputs",
    "publish_native_inputs",
    "open_execution",
    "bind_resolver",
    "ExecutionContext",
]

_SQL_LOG = logging.getLogger("terrine.sql")
# One count per process: snapshot tasks run in threads and share the log.
_STATEMENT_NUMBERS = itertools.count(1)

_INVALID = RefusalSpec(
    "terrine.execution.invalid_input_binding",
    "The event and history tables cannot be verified for this model ({reason}). "
    "Reopen the model on the declared tables and a supported connection.",
)


@dataclass(frozen=True, slots=True)
class PhysicalRelationId:
    kind: Literal["table", "sql_result"]
    catalog: str | None
    schema: str | None
    name: str
    definition_hash: str | None = None


class RelationHandle:
    __slots__ = ("_issuer_ref", "_key")

    def __init__(self, issuer: _Issuer, key: PhysicalRelationId) -> None:
        object.__setattr__(self, "_issuer_ref", weakref.ref(issuer))
        object.__setattr__(self, "_key", key)

    @property
    def _issuer(self) -> _Issuer | None:
        return self._issuer_ref()

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("relation handles are immutable")

    def __reduce__(self):
        raise TypeError("relation handles are live runtime authority and cannot be serialized")

    def __repr__(self) -> str:
        return "<RelationHandle opaque>"


class VerifiedInputBinding:
    __slots__ = ("_issuer", "_catalog_hash", "_units_hash", "_relations", "_con_identity")

    def __init__(
        self,
        issuer: _Issuer,
        catalog_hash: str,
        units_hash: str,
        relations: Mapping[PhysicalRelationId, RelationHandle],
        con: Any,
    ) -> None:
        object.__setattr__(self, "_issuer", issuer)
        object.__setattr__(self, "_catalog_hash", catalog_hash)
        object.__setattr__(self, "_units_hash", units_hash)
        object.__setattr__(self, "_relations", MappingProxyType(dict(relations)))
        object.__setattr__(self, "_con_identity", id(con))

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("verified input bindings are immutable")

    def __reduce__(self):
        raise TypeError("verified bindings cannot be deserialized into execution authority")


@dataclass(frozen=True, slots=True)
class _BackingFact:
    catalog: str
    schema: str
    table: str
    columns: tuple[str, ...]
    oid: int


class _Issuer:
    __slots__ = (
        "token",
        "con",
        "raw",
        "closed",
        "leases",
        "lock",
        "cleanup",
        "facts",
        "root_names",
        "root_identities",
        "handles",
        "catalog_hash",
        "units_hash",
        "namespace",
        "function_fingerprint",
        "__weakref__",
    )

    def __init__(self, con: Any, raw: Any, cleanup: Callable[[], None] | None = None) -> None:
        self.token = uuid.uuid4().hex
        self.con = con
        self.raw = raw
        self.closed = False
        self.leases = 0
        self.lock = threading.RLock()
        self.cleanup = cleanup
        self.facts: dict[PhysicalRelationId, _BackingFact] = {}
        self.root_names: dict[tuple[str, str], str] = {}
        self.root_identities: dict[tuple[str, str], PhysicalRelationId] = {}
        self.handles: dict[PhysicalRelationId, RelationHandle] = {}
        self.catalog_hash: str | None = None
        self.units_hash: str | None = None
        self.namespace: tuple[str, str] | None = None
        self.function_fingerprint: str | None = None

    def acquire(self) -> None:
        with self.lock:
            if self.closed:
                raise _INVALID.error(reason="publication owner is closed")
            self.leases += 1

    def release(self) -> None:
        cleanup = None
        with self.lock:
            self.leases -= 1
            if self.closed and self.leases == 0:
                cleanup, self.cleanup = self.cleanup, None
        if cleanup:
            cleanup()

    def close(self) -> None:
        cleanup = None
        with self.lock:
            self.closed = True
            if self.leases == 0:
                cleanup, self.cleanup = self.cleanup, None
        if cleanup:
            cleanup()


class PublishedInputs:
    __slots__ = ("con", "relations", "_issuer")

    def __init__(
        self, con: Any, relations: Mapping[PhysicalRelationId, RelationHandle], issuer: _Issuer
    ) -> None:
        object.__setattr__(self, "con", con)
        object.__setattr__(self, "relations", MappingProxyType(dict(relations)))
        object.__setattr__(self, "_issuer", issuer)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("published inputs are immutable")

    def close(self) -> None:
        self._issuer.close()

    def __enter__(self) -> PublishedInputs:
        if self._issuer.closed:
            raise _INVALID.error(reason="publication owner is closed")
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _hash(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


def _catalog_hash(catalog: Catalog) -> str:
    return _hash(catalog_payload(catalog))


def _units_hash(units: Mapping[str, Any] | None) -> str:
    return _hash(
        {
            key: vars(value)
            if hasattr(value, "__dict__")
            else [
                value.table,
                value.key,
                value.entered_at,
                value.exited_at,
                value.observed_from,
                value.observed_until,
            ]
            for key, value in sorted((units or {}).items())
        }
    )


_PUBLISHED_ISSUERS: dict[int, weakref.ReferenceType[_Issuer]] = {}
_PUBLISHED_ISSUERS_LOCK = threading.RLock()


def _register_published_backend(con: Any, issuer: _Issuer) -> None:
    key = id(con)

    def discard(reference: weakref.ReferenceType[_Issuer]) -> None:
        with _PUBLISHED_ISSUERS_LOCK:
            if _PUBLISHED_ISSUERS.get(key) is reference:
                _PUBLISHED_ISSUERS.pop(key, None)

    with _PUBLISHED_ISSUERS_LOCK:
        _PUBLISHED_ISSUERS[key] = weakref.ref(issuer, discard)


def _published_issuer(con: Any) -> _Issuer | None:
    with _PUBLISHED_ISSUERS_LOCK:
        reference = _PUBLISHED_ISSUERS.get(id(con))
        issuer = reference() if reference is not None else None
        return issuer if issuer is not None and issuer.con is con else None


def _check_published_namespace(issuer: _Issuer) -> None:
    if issuer.namespace is not None and _native._current_namespace(issuer.raw) != issuer.namespace:
        raise _INVALID.error(reason="published namespace changed")
    if (
        issuer.function_fingerprint is not None
        and _native.function_fingerprint(issuer.raw) != issuer.function_fingerprint
    ):
        raise _INVALID.error(reason="published function namespace changed")


def _check_fact_schema(raw: Any, fact: _BackingFact) -> None:
    qualified = ".".join(
        _native._quote_ident(value) for value in (fact.catalog, fact.schema, fact.table)
    )
    try:
        with _native.connection_lock(raw):
            raw.execute(f"SELECT * FROM {qualified} LIMIT 0")
            columns = tuple(column[0] for column in raw.description)
    except Exception as exc:
        raise _INVALID.error(reason="published backing relation no longer exists") from exc
    if columns != fact.columns:
        raise _INVALID.error(reason="published backing schema changed")


def _required_native_relations(
    catalog: Catalog, con: Any, *, units: Mapping[str, Any] | None = None
) -> tuple[PhysicalRelationId, ...]:
    issuer = _published_issuer(con)
    if issuer is None:
        return _native.required_relations(catalog, con, units=units)
    with issuer.lock:
        if issuer.closed:
            raise _INVALID.error(reason="publication owner is closed")
        if issuer.catalog_hash != _catalog_hash(catalog) or issuer.units_hash != _units_hash(units):
            raise _INVALID.error(reason="Catalog or roster declaration changed")
        _revalidate_backing(issuer, con)
        return tuple(issuer.facts)


@metadata_operation()
def verify_immutable_inputs(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    relations: Mapping[PhysicalRelationId, RelationHandle],
) -> VerifiedInputBinding:
    issuer = None
    for identity, handle in relations.items():
        if (
            not isinstance(handle, RelationHandle)
            or not isinstance(handle._issuer, _Issuer)
            or handle._key != identity
        ):
            raise _INVALID.error(reason="foreign or forged relation handle")
        if issuer is None:
            issuer = handle._issuer
        if handle._issuer is not issuer:
            raise _INVALID.error(reason="handles come from different publication owners")
        if issuer.handles.get(identity) is not handle:
            raise _INVALID.error(reason="handle is not registered by its issuing owner")
    if issuer is None:
        raise _INVALID.error(
            reason="publication is closed, empty, or belongs to another connection"
        )
    with issuer.lock:
        if issuer.closed or issuer.con is not con:
            raise _INVALID.error(
                reason="publication is closed, empty, or belongs to another connection"
            )
        if set(relations) != set(issuer.facts):
            raise _INVALID.error(reason="relation membership is missing or contains extra handles")
        if issuer.catalog_hash != _catalog_hash(catalog) or issuer.units_hash != _units_hash(units):
            raise _INVALID.error(reason="Catalog or roster declaration changed")
        _check_published_namespace(issuer)
        objects = _native.native_objects(issuer.raw)
        for fact in issuer.facts.values():
            if not any(
                obj.identity
                == tuple(
                    _native._ascii_key(value) for value in (fact.catalog, fact.schema, fact.table)
                )
                and obj.kind == "table"
                and obj.oid == fact.oid
                for obj in objects
            ):
                raise _INVALID.error(reason="published backing identity or generation changed")
            _check_fact_schema(issuer.raw, fact)
        return VerifiedInputBinding(
            issuer, _catalog_hash(catalog), _units_hash(units), relations, con
        )


def _resolve_relation(
    con: Any,
    relation: RelationSpec,
    catalog: Catalog,
    admitted: dict[tuple[str, str], Any],
    fingerprints: dict[tuple[str, str], str],
) -> Any:
    key = (relation.kind, relation.name if isinstance(relation, TableRef) else relation.sql)
    raw = _native.raw_connection(con)
    with _native.connection_lock(raw):
        fingerprint = _native.admission_fingerprint(catalog, relation, raw)
        if key in admitted:
            if fingerprints[key] != fingerprint:
                raise _INVALID.error(
                    reason="native relation definition or identity changed after Model binding"
                )
            return admitted[key]
        if isinstance(relation, TableRef):
            table = con.table(relation.name)
        else:
            admit_read_query(relation.sql, catalog.dialect, str(getattr(con, "name", "duckdb")))
            table = con.sql(relation.sql)
        admitted[key] = table
        fingerprints[key] = fingerprint
        return table


def _bind_native_resolver(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
) -> Callable[[RelationSpec], Any]:
    admitted: dict[tuple[str, str], Any] = {}
    fingerprints: dict[tuple[str, str], str] = {}
    if input_binding is not None:
        issuer = input_binding._issuer
        _validate_binding(input_binding, catalog, con, units)

        def resolve_published(relation: RelationSpec) -> Any:
            with issuer.lock, _native.connection_lock(issuer.raw):
                if issuer.closed and issuer.leases == 0:
                    raise _INVALID.error(reason="publication owner is closed")
                key = (
                    relation.kind,
                    relation.name if isinstance(relation, TableRef) else relation.sql,
                )
                storage_name = issuer.root_names.get(key)
                if storage_name is None:
                    raise _INVALID.error(reason="root has no issued stored-result substitution")
                return con.table(
                    storage_name,
                    database=issuer.namespace,
                )

        return resolve_published
    if _published_issuer(con) is not None:
        raise _INVALID.error(reason="issued publication requires its exact input binding")
    _native.required_relations(catalog, con, units=units)
    _native.raw_connection(con)

    def resolve(relation: RelationSpec) -> Any:
        return _resolve_relation(con, relation, catalog, admitted, fingerprints)

    return resolve


@metadata_fact
def _revalidate_backing(issuer: _Issuer, con: Any) -> None:
    _check_published_namespace(issuer)
    objects = _native.native_objects(issuer.raw)
    for fact in issuer.facts.values():
        if not any(
            obj.identity
            == tuple(_native._ascii_key(value) for value in (fact.catalog, fact.schema, fact.table))
            and obj.kind == "table"
            and obj.oid == fact.oid
            for obj in objects
        ):
            raise _INVALID.error(reason="published backing identity or generation changed")
    runtime = _native.raw_connection(con)
    if (
        runtime is not issuer.raw
        and issuer.namespace is not None
        and _native._current_namespace(runtime)[0] != issuer.namespace[0]
    ):
        raise _INVALID.error(reason="execution database differs from the issued backing")
    for fact in issuer.facts.values():
        _check_fact_schema(runtime, fact)


def _validate_binding(
    binding: VerifiedInputBinding,
    catalog: Catalog,
    con: Any,
    units: Mapping[str, Any] | None,
) -> None:
    issuer = binding._issuer
    with issuer.lock:
        if issuer.closed or issuer.con is not con:
            raise _INVALID.error(reason="owner is closed or execution connection changed")
        if binding._catalog_hash != _catalog_hash(catalog) or binding._units_hash != _units_hash(
            units
        ):
            raise _INVALID.error(reason="Catalog or roster declaration changed")
        _revalidate_backing(issuer, con)


def _execution_snapshot(
    catalog: Catalog,
    units: Mapping[str, Any] | None = None,
    binding: VerifiedInputBinding | None = None,
    *,
    backend: str = "duckdb",
) -> ExecutionSnapshot:
    generations = {
        json.dumps([kind, name], ensure_ascii=False, separators=(",", ":")): None
        for kind, names in (
            ("source", catalog.sources),
            ("dimension", catalog.dimensions),
            ("roster", units or {}),
        )
        for name in names
    }
    if binding is not None:
        for key in generations:
            generations[key] = binding._issuer.token
    return ExecutionSnapshot(
        snapshot_id=None,
        backend=backend,
        source_generations=generations,
        input_binding_id=binding._issuer.token if binding is not None else None,
        replay_equivalence="unverified",
    )


def _validate_leased_binding(
    binding: VerifiedInputBinding,
    catalog: Catalog,
    owner_con: Any,
    runtime_con: Any,
    units: Mapping[str, Any] | None,
) -> None:
    issuer = binding._issuer
    with issuer.lock:
        if issuer.con is not owner_con:
            raise _INVALID.error(reason="execution connection changed")
        if binding._catalog_hash != _catalog_hash(catalog) or binding._units_hash != _units_hash(
            units
        ):
            raise _INVALID.error(reason="Catalog or roster declaration changed")
        _revalidate_backing(issuer, runtime_con)


class ArrowReader(Protocol):
    """Owned Arrow statement results with explicit release and lazy consumption."""

    @property
    def schema(self) -> pa.Schema: ...
    def __iter__(self) -> ArrowReader: ...
    def __next__(self) -> pa.RecordBatch: ...
    def read_next_batch(self) -> pa.RecordBatch: ...
    def read_all(self) -> pa.Table: ...
    def close(self) -> None: ...
    def __enter__(self) -> ArrowReader: ...
    def __exit__(self, *args: Any) -> Any: ...


class _ClosingArrowReader:
    """Couple a PyArrow reader to the lifetime of its driver resources."""

    def __init__(
        self,
        reader: pa.RecordBatchReader,
        close_source: Callable[[], None],
    ) -> None:
        self._reader: pa.RecordBatchReader | None = reader
        self._close_source: Callable[[], None] | None = close_source
        self._schema = reader.schema

    @property
    def schema(self) -> pa.Schema:
        return self._schema

    def replace_schema_metadata(
        self, metadata: Mapping[bytes, bytes] | None
    ) -> _ClosingArrowReader:
        self._schema = self._schema.with_metadata(metadata)
        return self

    def __iter__(self) -> _ClosingArrowReader:
        return self

    def __next__(self) -> pa.RecordBatch:
        reader = self._reader
        if reader is None:
            raise StopIteration
        try:
            return next(reader)
        except StopIteration:
            self.close()
            raise
        except BaseException:
            self.close()
            raise

    def read_next_batch(self) -> pa.RecordBatch:
        return next(self)

    def read_all(self) -> pa.Table:
        reader = self._reader
        if reader is None:
            return pa.Table.from_batches([], schema=self._schema)
        try:
            return reader.read_all()
        finally:
            self.close()

    def close(self) -> None:
        close_source, self._close_source = self._close_source, None
        reader, self._reader = self._reader, None
        try:
            if close_source is not None:
                close_source()
        finally:
            if reader is not None:
                reader.close()

    def __enter__(self) -> _ClosingArrowReader:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class _Statement:
    """One submitted statement, identified alike in the log and in a failure."""

    number: int
    step: str
    backend: str
    sql: str

    def annotate(self, failure: Exception) -> None:
        """Say which statement a backend exception came from; refusals explain themselves."""
        if not isinstance(failure, TerrineError):
            failure.add_note(
                f"Terrine statement {self.number} ({self.step}) failed: "
                f"{len(self.sql.encode()):,} bytes of {self.backend} SQL. To see the SQL, "
                'set logging.getLogger("terrine.sql") to DEBUG and run again.'
            )


class _StatementReader:
    """Annotate failures while a statement's rows are read, wherever that happens."""

    def __init__(self, reader: ArrowReader, statement: _Statement) -> None:
        self._reader = reader
        self._statement = statement

    @property
    def schema(self) -> pa.Schema:
        return self._reader.schema

    def __iter__(self) -> _StatementReader:
        return self

    def __next__(self) -> pa.RecordBatch:
        try:
            return next(self._reader)
        except StopIteration:
            raise
        except Exception as exc:
            self._statement.annotate(exc)
            raise

    def read_next_batch(self) -> pa.RecordBatch:
        return next(self)

    def read_all(self) -> pa.Table:
        try:
            return self._reader.read_all()
        except Exception as exc:
            self._statement.annotate(exc)
            raise

    def close(self) -> None:
        self._reader.close()

    def __enter__(self) -> _StatementReader:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()


class ExecutionSession(Protocol):
    """Backend-owned query admission, execution and transaction lifetime.

    ``check_query`` admits compiled SQL and returns the statement to submit.
    """

    backend: str

    def check_query(self, sql: str) -> str: ...
    def execute(self, con: Any, query: Any, sql: str) -> pa.Table: ...
    def batches(self, con: Any, query: Any, sql: str, *, chunk_size: int) -> ArrowReader: ...
    def close(self) -> None: ...


class _DuckDBSession:
    """A private DuckDB cursor holding one owned transaction."""

    backend = "duckdb"

    def __init__(self, raw: Any) -> None:
        self.raw = raw

    def check_query(self, sql: str) -> str:
        _native.check_native_functions(self.raw, sql, None)
        return sql

    def execute(self, con: Any, query: Any, sql: str) -> pa.Table:
        from ibis.backends.duckdb.converter import DuckDBPyArrowData

        try:
            con._run_pre_execute_hooks(query)
            if query.as_table().schema().geospatial:
                con._load_extensions(["spatial"])
        finally:
            invalidate_metadata()
        table = self.raw.sql(sql).to_arrow_table()
        return query.__pyarrow_result__(table, data_mapper=DuckDBPyArrowData)

    def batches(self, con: Any, query: Any, sql: str, *, chunk_size: int) -> ArrowReader:
        import pyarrow_hotfix  # noqa: F401

        try:
            con._run_pre_execute_hooks(query)
        finally:
            invalidate_metadata()
        relation = self.raw.sql(sql)

        def batches():
            with contextlib.closing(relation.to_arrow_reader(batch_size=chunk_size)) as reader:
                yield from reader

        source = batches()
        reader = pa.RecordBatchReader.from_batches(query.as_table().schema().to_pyarrow(), source)
        return _ClosingArrowReader(reader, source.close)

    def close(self) -> None:
        try:
            self.raw.execute("COMMIT")
        except Exception:
            try:
                self.raw.execute("ROLLBACK")
            except Exception:
                pass
        finally:
            self.raw.close()


@dataclass(slots=True)
class ExecutionContext:
    con: Any
    snapshot: ExecutionSnapshot
    _resolver: Callable[[RelationSpec], Any]
    _session: ExecutionSession | None = None
    owner_con: Any = None
    _revalidate: Callable[[], None] | None = None
    _preflight: Callable[[Any], str] | None = None
    _admit: Callable[..., None] | None = None

    def resolve(self, relation: RelationSpec) -> Any:
        if self._session is None:
            raise _SNAPSHOT_UNAVAILABLE.error(reason="execution context is closed")
        return self._resolver(relation)

    def admit(self, *queries: Any) -> None:
        """Admit every primitive the given relations need before any of them runs.

        Verified providers need no admission; an unverified provider witnesses
        the primitives once per context, so a Frame that passes all of its
        relations here is refused, if at all, before its first source read.
        """
        if self._session is None:
            raise _SNAPSHOT_UNAVAILABLE.error(reason="execution context is closed")
        if self._admit is not None:
            self._admit(*queries)

    @metadata_operation()
    def _check_query(self, query: Any) -> tuple[ExecutionSession, str]:
        if self._revalidate is not None:
            self._revalidate()
        session = self._session
        if session is None:
            raise _SNAPSHOT_UNAVAILABLE.error(reason="execution context is closed")
        if self._preflight is not None:
            sql = self._preflight(query)
        else:
            try:
                sql = self.con.compile(query)
            except Exception as exc:
                raise _SNAPSHOT_UNAVAILABLE.error(
                    reason="compiled query could not be inspected"
                ) from exc
        return session, session.check_query(sql)

    def _statement(self, query: Any, step: str) -> tuple[ExecutionSession, _Statement]:
        """Admit, number and log one statement, immediately before it is submitted."""
        session, sql = self._check_query(query)
        statement = _Statement(next(_STATEMENT_NUMBERS), step, session.backend, sql)
        _SQL_LOG.debug("statement %d (%s), %s:\n%s", statement.number, step, statement.backend, sql)
        return session, statement

    def execute(self, query: Any, *, step: str = "query") -> pa.Table:
        session, statement = self._statement(query, step)
        try:
            return session.execute(self.con, query, statement.sql)
        except Exception as exc:
            statement.annotate(exc)
            raise

    def to_arrow_batches(
        self, query: Any, *, step: str = "query", chunk_size: int = 65_536
    ) -> ArrowReader:
        """Stream the same SQL whose native function ownership was admitted."""
        session, statement = self._statement(query, step)
        try:
            reader = session.batches(self.con, query, statement.sql, chunk_size=chunk_size)
        except Exception as exc:
            statement.annotate(exc)
            raise
        return _StatementReader(reader, statement)

    def close(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            session.close()


@contextlib.contextmanager
def _open_native_execution(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
) -> Generator[ExecutionContext]:
    if input_binding is not None:
        _validate_binding(input_binding, catalog, con, units)
        issuer = input_binding._issuer
        issuer.acquire()
        raw = None
        context = None
        try:
            with issuer.lock, _native.connection_lock(issuer.raw):
                raw = issuer.raw.cursor()
                private = ibis.duckdb.from_connection(raw)
                _native.restore_semantic_settings(issuer.raw, raw)
                _native.begin_owned_transaction(raw)

            admitted: dict[str, Any] = {}

            def validate() -> None:
                _validate_leased_binding(input_binding, catalog, con, private, units)

            def resolve_published(relation: RelationSpec) -> Any:
                validate()
                key = (
                    relation.kind,
                    relation.name if isinstance(relation, TableRef) else relation.sql,
                )
                storage_name = issuer.root_names.get(key)
                if storage_name is None:
                    raise _INVALID.error(reason="root has no issued stored-result substitution")
                if storage_name not in admitted:
                    # Fully qualified backing tables are read-only; keep schemas only
                    # for this execution, after validating the live binding above.
                    admitted[storage_name] = private.table(
                        storage_name,
                        database=issuer.namespace,
                    )
                return admitted[storage_name]

            resolver = resolve_published
            validate()
            context = ExecutionContext(
                private,
                _execution_snapshot(catalog, units, binding=input_binding),
                resolver,
                _session=_DuckDBSession(raw),
                _admit=_native.exact_arithmetic_admission(private),
                _revalidate=validate,
                owner_con=con,
            )
            yield context
        finally:
            if context is not None:
                context.close()
            elif raw is not None:
                raw.close()
            issuer.release()
        return
    origin = _native.raw_connection(con)
    raw = None
    context = None
    try:
        with _native.connection_lock(origin):
            _native.verify_native_backend(con)
            raw = origin.cursor()
            private = ibis.duckdb.from_connection(raw)
            _native.restore_semantic_settings(origin, raw)
            _native.begin_owned_transaction(raw)
        resolver = bind_resolver(catalog, private, units=units)
        context = ExecutionContext(
            private,
            _execution_snapshot(catalog, units),
            resolver,
            _session=_DuckDBSession(raw),
            _admit=_native.exact_arithmetic_admission(private),
            owner_con=con,
        )
        yield context
    finally:
        if context is not None:
            context.close()
        elif raw is not None:
            raw.close()


@contextlib.contextmanager
def _open_postgres_execution(
    provider: Any,
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
) -> Generator[ExecutionContext]:
    """Read through a private connection so the caller's transaction is never touched."""
    from terrine.execution import _postgres

    owned = _postgres.owned_connection(con)
    session = _postgres.PostgresSession(owned)
    context = None
    try:
        private = ibis.postgres.from_connection(owned)
        resolver = provider.bind_resolver(
            catalog, private, units=units, input_binding=input_binding
        )
        context = ExecutionContext(
            private,
            _execution_snapshot(catalog, units, backend="postgres"),
            resolver,
            _session=session,
            owner_con=con,
        )
        yield context
    finally:
        if context is not None:
            context.close()
        else:
            session.close()


type _StudyRoots = Callable[[], tuple[RelationSpec, ...] | None]


@contextlib.contextmanager
def _open_bigquery_execution(
    provider: Any,
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
    study_roots: _StudyRoots | None = None,
) -> Generator[ExecutionContext]:
    """Read in a private session transaction so the caller's client is never touched."""
    from terrine.execution import _bigquery

    session = _bigquery.owned_session(con)
    context = None
    try:
        private = ibis.bigquery.from_connection(
            session.client,
            storage_client=session.storage,
            dataset_id=f"{con.data_project}.{con.dataset}" if con.dataset else "",
        )
        resolver = provider.bind_resolver(
            catalog,
            private,
            units=units,
            input_binding=input_binding,
            _study_roots=study_roots,
            _partition_owner=con,
        )

        def preflight(query: Any) -> str:
            try:
                return private.compile(query.as_table(), pretty=False)
            except Exception as exc:
                raise _SNAPSHOT_UNAVAILABLE.error(
                    reason="compiled query could not be inspected"
                ) from exc

        context = ExecutionContext(
            private,
            _execution_snapshot(catalog, units, backend="bigquery"),
            resolver,
            _session=session,
            owner_con=con,
            _preflight=preflight,
        )
        yield context
    finally:
        if context is not None:
            context.close()
        else:
            session.close()


@contextlib.contextmanager
def _open_snowflake_execution(
    provider: Any,
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
) -> Generator[ExecutionContext]:
    """Pin every read to one Time Travel instant; only reads touch the caller's
    connection, so there is no private session to open or close."""
    from terrine.execution import _snowflake

    session = _snowflake.SnowflakeSession.open(con)
    context = None
    try:
        resolver = provider.bind_resolver(
            catalog, con, units=units, input_binding=input_binding, session=session
        )
        context = ExecutionContext(
            con,
            _execution_snapshot(catalog, units, backend="snowflake"),
            resolver,
            _session=session,
            owner_con=con,
        )
        yield context
    finally:
        if context is not None:
            context.close()
        else:
            session.close()


def required_relations(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    engine: Engine | None = None,
) -> tuple[PhysicalRelationId, ...]:
    from terrine.execution.backend import backend_provider

    return backend_provider(con, engine=engine).required_relations(catalog, con, units=units)


def bind_resolver(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
    engine: Engine | None = None,
) -> Callable[[RelationSpec], Any]:
    from terrine.execution.backend import backend_provider

    return backend_provider(con, engine=engine).bind_resolver(
        catalog, con, units=units, input_binding=input_binding
    )


def open_execution(
    catalog: Catalog,
    con: Any,
    *,
    units: Mapping[str, Any] | None = None,
    input_binding: VerifiedInputBinding | None = None,
    engine: Engine | None = None,
    _study_roots: _StudyRoots | None = None,
) -> contextlib.AbstractContextManager[ExecutionContext]:
    from terrine.execution.backend import backend_provider

    return backend_provider(con, engine=engine).open_execution(
        catalog, con, units=units, input_binding=input_binding, _study_roots=_study_roots
    )


def publish_native_inputs(
    catalog: Catalog,
    *,
    con: Any,
    units: Mapping[str, Any] | None = None,
    budget: Budget | None = None,
) -> PublishedInputs:
    """Capture native roots, optionally refusing unknown/over-budget scans before reading."""
    from terrine.execution._publish import publish
    from terrine.execution.backend import backend_capabilities

    capabilities = backend_capabilities(con)
    if capabilities.retained_snapshot is False:
        capabilities.require(
            "retained_snapshot",
            backend=str(getattr(con, "name", type(con).__name__)).casefold(),
            route="Materialize directly, or capture inputs with the local DuckDB runtime.",
        )

    return publish(catalog, con=con, units=units, budget=budget)


def _capture_native_inputs(
    catalog: Catalog,
    *,
    con: Any,
    units: Mapping[str, Any] | None,
    budget: Budget,
    retained_path: Path,
    source_names: frozenset[str] | None = None,
    dimension_names: frozenset[str] | None = None,
    unit_names: frozenset[str] | None = None,
) -> PublishedInputs:
    from terrine.execution._publish import publish

    return publish(
        catalog,
        con=con,
        units=units,
        budget=budget,
        retained_path=retained_path,
        source_names=source_names,
        dimension_names=dimension_names,
        unit_names=unit_names,
    )


def _bind_native_inputs(
    catalog: Catalog,
    *,
    units: Mapping[str, Any] | None,
    raw: Any,
    roots: tuple[dict[str, Any], ...],
) -> PublishedInputs:
    try:
        managed = ibis.duckdb.from_connection(raw)
        issuer = _Issuer(managed, raw)
        issuer.catalog_hash = _catalog_hash(catalog)
        issuer.units_hash = _units_hash(units)
        issuer.namespace = _native._current_namespace(raw)
        issuer.function_fingerprint = _native.function_fingerprint(raw)
        objects = _native.native_objects(raw)
        for entry in roots:
            identity = PhysicalRelationId(**entry["identity"])
            storage = entry["storage_name"]
            key = (entry["kind"], entry["relation_key"])
            matches = [
                obj
                for obj in objects
                if obj.kind == "table" and obj.name.casefold() == storage.casefold()
            ]
            if len(matches) != 1:
                raise _SNAPSHOT_UNAVAILABLE.error(
                    reason="retained snapshot table identity is not unique"
                )
            obj = matches[0]
            qualified = ".".join(
                _native._quote_ident(value) for value in (obj.catalog, obj.schema, obj.name)
            )
            raw.execute(f"SELECT * FROM {qualified} LIMIT 0")
            columns = tuple(column[0] for column in raw.description)
            issuer.facts[identity] = _BackingFact(
                obj.catalog, obj.schema, obj.name, columns, obj.oid
            )
            issuer.handles[identity] = RelationHandle(issuer, identity)
            issuer.root_names[key] = storage
            issuer.root_identities[key] = identity
        issuer.cleanup = raw.close
        _register_published_backend(managed, issuer)
        return PublishedInputs(managed, issuer.handles, issuer)
    except BaseException:
        raw.close()
        raise
