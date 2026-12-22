from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import replace
from functools import partial
from typing import Any, Protocol

import ibis

from terrine.errors import RefusalSpec
from terrine.execution._metadata import metadata_operation
from terrine.runtime._relocation import _hash, _Imports, _json, _key
from terrine.runtime.arrow import (
    _OUTPUT_RUN,
    ArrowOutput,
    _output_binding,
    _owner_output_directory,
    _task_key,
)
from terrine.runtime.backends.base import CostProvider, PublicationReceipt
from terrine.runtime.cost import _AUTHORITY, ScanAuthorization, ScanEvidence, ScanPhase
from terrine.runtime.events import read_run_events
from terrine.runtime.execute import RunReceipt, execute_plan
from terrine.runtime.owner import RuntimeOwner
from terrine.runtime.planner import RefreshPlan, plan_refresh
from terrine.runtime.saved_plan import (
    _INVALID as _SAVED_PLAN_MISMATCH,
)
from terrine.runtime.saved_plan import (
    DestinationRef,
    ModelReference,
    ModelResolver,
    SavedPlan,
    _bind_saved_plan,
    resolve_plan,
)
from terrine.runtime.schema import check_runtime_schema
from terrine.runtime.snapshot import (
    ReopenableSnapshot,
    SnapshotAuthority,
    _assert_owner_connection,
    _SnapshotContext,
)
from terrine.runtime.state import RuntimeStore
from terrine.runtime.status import _recover_interrupted_runs, cancel_run, get_run

__all__ = [
    "CostProvider",
    "DesignExecutor",
    "Executor",
    "RunReceipt",
    "ScanAuthorization",
    "ScanAuthorizingExecutor",
    "ScanEvidence",
    "ScanPhase",
    "cancel_run",
    "find_run_by_request_key",
    "get_run",
    "open_published_frame",
    "open_published_generation",
    "plan_refresh",
    "read_run_events",
    "run_plan",
    "run_serialized_plan",
]

_EXECUTOR_UNAVAILABLE = RefusalSpec(
    "terrine.runtime.executor_unavailable",
    "No owner execution callbacks are configured for this runtime.",
)
_INVALID_REQUEST = RefusalSpec(
    "terrine.runtime.plan_request_invalid", "Owner plan request input {field} is invalid: {reason}."
)


class Executor(Protocol):
    """Owner-provided callbacks that execute bounded tasks and publish a generation."""

    def run_task(self, task: Any, dependencies: Any) -> Any: ...

    def publish(self, plan: RefreshPlan, outputs: Any, lease: Any, run_id: str) -> Any: ...


class ScanAuthorizingExecutor(Executor, Protocol):
    """Owner executor that attests all reads, including snapshot reopening and retries."""

    def authorize_scan(self, plan: RefreshPlan) -> ScanAuthorization: ...


def run_plan(
    plan: RefreshPlan,
    *,
    con: Any,
    namespace: str,
    request_key: str | None = None,
    destination: DestinationRef | None = None,
    executor: Executor | None = None,
    max_active_runs: int | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> RunReceipt:
    """Run a plan under owner execution callbacks, replaying destination-scoped keys."""
    from terrine.runtime.execute import _verify_replay
    from terrine.runtime.planner import admit_execution

    admit_execution(plan, namespace=namespace)
    if request_key is not None:
        if destination is None:
            raise ValueError("destination is required with a request_key")
        _recover_interrupted_runs(con, namespace=namespace, plan=plan)
        existing = find_run_by_request_key(
            request_key, destination=destination, con=con, namespace=namespace
        )
        if existing is not None:
            store = RuntimeStore(con, namespace=namespace)
            store.initialize()
            fingerprint = con.execute(
                f"SELECT fingerprint FROM {store._schema}.runtime_runs WHERE run_id=?",
                [existing.run_id],
            ).fetchone()
            if fingerprint is None or fingerprint[0] != plan.definition.fingerprint:
                from terrine.errors import RefusalSpec

                raise RefusalSpec(
                    "terrine.runtime.request_key_conflict",
                    "Request key is already bound to a different plan.",
                ).error()
            if existing.state in {"running", "cancel_requested", "succeeded", "cancelled"}:
                _verify_replay(plan, existing, con=con, namespace=namespace)
                if existing.state in {"succeeded", "cancelled"}:
                    from terrine.runtime.execute import _release_run_snapshot_refs

                    _release_run_snapshot_refs(store, plan.snapshot_id, existing.run_id)
                _record_result_partitions(plan, existing, con=con, namespace=namespace)
                return existing
            run_id = existing.run_id
        else:
            run_id = str(uuid.uuid4())
    else:
        if destination is not None:
            raise ValueError("destination is only used with a request_key")
        run_id = str(uuid.uuid4())
    if executor is None:
        raise _EXECUTOR_UNAVAILABLE.error()
    receipt = execute_plan(
        plan,
        con=con,
        namespace=namespace,
        run_id=run_id,
        request_key=request_key,
        destination=destination,
        max_active_runs=max_active_runs,
        cancelled=cancelled,
        run_task=executor.run_task,
        authorize_scan=getattr(executor, "authorize_scan", None),
        _snapshot_owner=(
            executor.authority.owner if isinstance(executor, _SnapshotBoundExecutor) else None
        ),
        publish=lambda current_plan, outputs, lease: executor.publish(
            current_plan, outputs, lease, run_id
        ),
    )
    _record_result_partitions(plan, receipt, con=con, namespace=namespace)
    return receipt


def _verify_imported_replay(
    saved: SavedPlan,
    plan: RefreshPlan,
    request_key: str | None,
    receipt: RunReceipt | None,
    *,
    con: Any,
    snapshot_authority: SnapshotAuthority | None,
) -> str | None:
    if isinstance(snapshot_authority, SnapshotAuthority):
        owner = snapshot_authority.owner
        _assert_owner_connection(owner, con)
    else:
        try:
            owner = RuntimeOwner.from_connection(con)
        except ValueError:
            return None
    imported = _Imports.read(owner)
    if imported is None:
        return None
    plan_record = imported.records.get(_key("plan", saved.namespace, saved.plan_hash))
    if plan_record is None:
        if _key("snapshot", saved.namespace, plan.snapshot_id) in imported.records:
            raise _SAVED_PLAN_MISMATCH.error(reason="plan is not in the verified import")
        return None
    if request_key is None:
        raise _SAVED_PLAN_MISMATCH.error(reason="imported plan needs its original request")
    destination = _json(saved.destination.to_dict()).decode()
    digest = _hash(_json((plan.definition.fingerprint, destination)))
    record = (
        None
        if receipt is None
        else imported.records.get(_key("request", saved.namespace, request_key, receipt.run_id))
    )
    if record is None:
        record = imported.records.get(
            _key("planned_request", saved.namespace, request_key, saved.plan_hash)
        )
    if record is None or record.digest != digest:
        raise _SAVED_PLAN_MISMATCH.error(reason="request is not in the verified import")
    return owner.reference if saved.model.owner_key == plan_record.origin else None


class _ImportedModelResolver:
    def __init__(self, resolver: ModelResolver, owner_key: str) -> None:
        self.resolver = resolver
        self.owner_key = owner_key

    def resolve(self, reference: ModelReference):
        return self.resolver.resolve(replace(reference, owner_key=self.owner_key))


def run_serialized_plan(
    serialized: bytes | str,
    *,
    con: Any,
    namespace: str,
    request_key: str | None = None,
    destination: DestinationRef | None = None,
    executor: Any | None = None,
    resolver: ModelResolver | None = None,
    snapshot_authority: SnapshotAuthority | None = None,
    max_active_runs: int | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> RunReceipt:
    """Execute the saved schedule, or replay the exact durable request if already run."""
    document = json.loads(serialized)
    bound_executor = None
    if isinstance(document, dict) and "plan_json" in document:
        saved_plan = SavedPlan.from_json(serialized)
        embedded_plan = _bind_saved_plan(saved_plan, namespace=namespace)
        from terrine.runtime.planner import admit_execution

        admit_execution(
            embedded_plan, namespace=namespace, saved_plan_version=saved_plan.schema_version
        )
        saved_plan_destination = saved_plan.destination
        if destination is not None and destination != saved_plan_destination:
            raise _SAVED_PLAN_MISMATCH.error(reason="supplied destination differs from saved plan")
        existing = None
        if request_key is not None:
            destination = saved_plan_destination
            existing = find_run_by_request_key(
                request_key, destination=destination, con=con, namespace=namespace
            )
        elif destination is not None:
            raise ValueError("destination is only used with a request_key")
        imported_model_key = _verify_imported_replay(
            saved_plan,
            embedded_plan,
            request_key,
            existing,
            con=con,
            snapshot_authority=snapshot_authority,
        )
        if existing is not None:
            store = RuntimeStore(con, namespace=namespace)
            store.initialize()
            fingerprint = con.execute(
                f"SELECT fingerprint FROM {store._schema}.runtime_runs WHERE run_id=?",
                [existing.run_id],
            ).fetchone()
            if fingerprint is None or fingerprint[0] != embedded_plan.definition.fingerprint:
                raise RefusalSpec(
                    "terrine.runtime.request_key_conflict",
                    "Request key is already bound to a different plan.",
                ).error()
            if existing.state in {"running", "cancel_requested", "succeeded", "cancelled"}:
                return run_plan(
                    embedded_plan,
                    con=con,
                    namespace=namespace,
                    request_key=request_key,
                    destination=destination,
                )
        built_in = executor is None
        if built_in and embedded_plan.tasks and embedded_plan.definition.execution_mode != "design":
            raise _SAVED_PLAN_MISMATCH.error(
                reason="physical_jobs_required",
                route=(
                    "Replan with OwnerPlanner for built-in execution, "
                    "or supply the custom executor for the recorded task schedule."
                ),
            )
        if resolver is None or snapshot_authority is None:
            raise ValueError("saved plans require an owner resolver and snapshot authority")
        if imported_model_key is not None:
            resolver = _ImportedModelResolver(resolver, imported_model_key)
        plan, model, construction, _saved_plan_destination = resolve_plan(
            saved_plan, resolver=resolver, namespace=namespace
        )
        from terrine.spec.dataset import DatasetDefinition

        design = (
            construction.base_design
            if isinstance(construction, DatasetDefinition)
            else construction
        )
        receipt_namespace = namespace
        if not plan.tasks and (base := plan.definition.reuse_base_generation) is not None:
            # SQL schema names can be aliases; retained artifact paths cannot.
            store = RuntimeStore(con, namespace=namespace)
            recipe = con.execute(
                f"SELECT d.recipe_json FROM {store._schema}.runtime_dataset_recipes d "
                f"JOIN {store._schema}.runtime_snapshot_manifests s USING(dataset, generation) "
                "WHERE d.dataset=? AND d.generation=? AND s.snapshot_id=?",
                [plan.dataset, base, plan.snapshot_id],
            ).fetchone()
            if recipe is not None:
                original = SavedPlan.from_json(recipe[0])
                bound = _bind_saved_plan(original, namespace=original.namespace)
                if (
                    original.namespace.lower() != namespace.lower()
                    or bound.snapshot_id != plan.snapshot_id
                    or bound.dataset != plan.dataset
                ):
                    raise _SAVED_PLAN_MISMATCH.error(reason="reuse base does not bind the snapshot")
                receipt_namespace = original.namespace
        receipt = snapshot_authority.find_retained(plan.snapshot_id, namespace=receipt_namespace)
        if receipt.model_hash != model.model_hash:
            raise RefusalSpec(
                "terrine.runtime.saved_plan_mismatch",
                "Saved plan reconstruction failed verification "
                "(retained snapshot Model declaration differs).",
            ).error()
        from terrine.execution.gates import enforce_shape_budget

        enforce_shape_budget(design.shape, plan.budget)
        snapshot_executor = executor
        if built_in:
            _preflight_design_partitions(plan)
            budget = plan.budget
            if not plan.tasks and budget is not None and budget.max_scan_bytes is not None:
                # Admission above already verified the reuse fence. This path reads no sources.
                budget = replace(budget, max_scan_bytes=None)
            preflight_runtime_shape(design, budget)
            output_directory = _owner_output_directory(
                snapshot_authority.owner.reference, namespace, plan.definition.fingerprint
            )
            snapshot_executor = DesignExecutor(
                model,
                design,
                plan,
                con,
                namespace=namespace,
                dataset_definition=saved_plan.restore_dataset_definition(),
                output_root=snapshot_authority.owner.snapshot_root / output_directory,
                _output_owner=snapshot_authority.owner,
            )
        if not callable(getattr(snapshot_executor, "run_snapshot_task", None)):
            raise ValueError("saved plans require an executor with run_snapshot_task")
        bound_executor = _SnapshotBoundExecutor(
            snapshot_executor, snapshot_authority, receipt, con, namespace, use_image=built_in
        )
    else:
        plan = RefreshPlan.deserialize(serialized)
    try:
        return run_plan(
            plan,
            con=con,
            namespace=namespace,
            request_key=request_key,
            destination=destination,
            executor=bound_executor if bound_executor is not None else executor,
            max_active_runs=max_active_runs,
            cancelled=cancelled,
        )
    finally:
        if bound_executor is not None:
            bound_executor.close()


class _SnapshotBoundExecutor:
    def __init__(
        self,
        executor: Any,
        authority: SnapshotAuthority,
        receipt: ReopenableSnapshot,
        con: Any,
        namespace: str,
        *,
        use_image: bool,
    ) -> None:
        self.executor = executor
        self.authority = authority
        self.receipt = receipt
        self.con = con
        self.namespace = namespace
        self._image = ExitStack() if use_image else None
        self._reader: Callable[[], _SnapshotContext] | None = None

    def close(self) -> None:
        if self._image is not None:
            self._image.close()

    def _context(self) -> _SnapshotContext:
        if self._image is None:
            return self.authority.reopen(self.receipt, con=self.con, namespace=self.namespace)
        if self._reader is None:
            self._reader = self._image.enter_context(
                self.authority._run_image(self.receipt, con=self.con, namespace=self.namespace)
            )
        return self._reader()

    def authorize_scan(self, plan: RefreshPlan) -> ScanAuthorization:
        authorize = getattr(self.executor, "authorize_scan", None)
        if not callable(authorize):
            raise _AUTHORITY.error()
        return authorize(plan)

    def run_task(self, task: Any, dependencies: Any) -> Any:
        with self._context() as context:
            return self.executor.run_snapshot_task(context, task, dependencies)

    def publish(self, plan: RefreshPlan, outputs: Any, lease: Any, run_id: str) -> Any:
        if self._image is not None and self._reader is None and plan.tasks:
            # A retry can reach publication with every output already persisted.
            # Verify retained input again on the new attempt, even without a pending job.
            with self._context():
                pass
        return self.executor.publish(plan, outputs, lease, run_id)


def find_run_by_request_key(
    request_key: str,
    *,
    destination: DestinationRef,
    con: Any,
    namespace: str,
) -> RunReceipt | None:
    if not isinstance(request_key, str) or not request_key.strip() or len(request_key) > 256:
        raise _INVALID_REQUEST.error(reason="invalid_request_key", field="request_key")
    if not isinstance(destination, DestinationRef):
        raise _INVALID_REQUEST.error(reason="wrong_type", field="destination")
    store = RuntimeStore(con, namespace=namespace)
    store.initialize()
    schema = store._schema
    _recover_interrupted_runs(con, namespace=namespace)
    destination_json = json.dumps(destination.to_dict(), sort_keys=True, separators=(",", ":"))
    row = con.execute(
        f"SELECT run_id,state,published_generation FROM {schema}.runtime_runs "
        "WHERE request_key=? AND destination_json=?",
        [request_key, destination_json],
    ).fetchone()
    return RunReceipt(*row) if row is not None else None


def _record_result_partitions(
    plan: RefreshPlan, receipt: RunReceipt, *, con: Any, namespace: str
) -> None:
    if receipt.state != "succeeded":
        return
    store = RuntimeStore(con, namespace=namespace)
    store.initialize()
    schema = store._schema
    dependencies = {dependency for task in plan.tasks for dependency in task.dependencies}
    results = sorted(task.task_id for task in plan.tasks if task.task_id not in dependencies)
    if not results:
        return
    for partition in results:
        con.execute(
            f"INSERT INTO {schema}.runtime_run_results VALUES (?, ?) ON CONFLICT DO NOTHING",
            [receipt.run_id, partition],
        )


def open_published_generation(receipt: RunReceipt, *, con: Any, namespace: str) -> ibis.Table:
    """Open only partitions recorded for the exact run publication receipt."""
    if not isinstance(receipt, RunReceipt) or receipt.state != "succeeded":
        raise ValueError("a succeeded run receipt is required")
    if receipt.published_generation is None:
        raise ValueError("run receipt has no published generation")
    store = RuntimeStore(con, namespace=namespace)
    check_runtime_schema(con, namespace)
    schema = store._schema
    row = con.execute(
        f"SELECT dataset,state,published_generation FROM {schema}.runtime_runs WHERE run_id=?",
        [receipt.run_id],
    ).fetchone()
    if row is None or row[1] != "succeeded" or row[2] != receipt.published_generation:
        raise ValueError("run receipt does not match authoritative runtime state")
    from terrine.runtime.backends.duckdb import DuckDBBackend

    backend = DuckDBBackend(con, namespace=namespace)
    publication = con.execute(
        f"SELECT dataset,generation,version FROM {schema}.runtime_run_publications WHERE run_id=?",
        [receipt.run_id],
    ).fetchone()
    if (
        publication is None
        or publication[0] != row[0]
        or publication[1] != receipt.published_generation
    ):
        raise ValueError("run has no matching durable publication receipt")
    partitions = con.execute(
        f"SELECT p.partition FROM {schema}.runtime_run_results p "
        f"JOIN {schema}.runtime_partitions r ON r.partition=p.partition "
        "WHERE p.run_id=? AND r.dataset=? AND r.generation=? ORDER BY p.partition",
        [receipt.run_id, publication[0], publication[1]],
    ).fetchall()
    if not partitions:
        raise ValueError("published generation has no retained partitions")
    published = PublicationReceipt(
        publication[0], publication[1], publication[2], tuple(item[0] for item in partitions)
    )
    relations = [
        backend.read_relation(published, partition, ibis_backend=None)
        for (partition,) in partitions
    ]
    return relations[0] if len(relations) == 1 else ibis.union(*relations, distinct=False)


def preflight_runtime_shape(design: Any, budget: Any = None) -> None:
    from terrine.compile.materialize import preflight_materialization_shape
    from terrine.execution.gates import enforce_shape_budget
    from terrine.runtime.materialize import ensure_runtime_expressions_supported

    enforce_shape_budget(design.shape, budget)
    ensure_runtime_expressions_supported(design)
    preflight_materialization_shape(design, budget)


def _preflight_design_partitions(plan: RefreshPlan) -> None:
    partitions = {task.partition for task in plan.tasks if task.layer == "frame"}
    if len(partitions) > 1:
        raise RefusalSpec(
            "terrine.runtime.design_partition_unsupported",
            "The built-in Design executor supports one output partition; use a "
            "single-partition plan or a custom executor with per-partition bounds.",
        ).error()


def _restore_persisted_layer(context: Any, arrow: Any, name: str):
    """Restore a retained anchor relation in the snapshot connection."""
    from contextlib import nullcontext

    raw = context.con.con
    with arrow.open() if isinstance(arrow, ArrowOutput) else nullcontext(arrow) as source:
        raw.register(name + "_input", source)
        try:
            raw.execute(f'CREATE TEMP TABLE "{name}" AS SELECT * FROM "{name}_input"')
        finally:
            raw.unregister(name + "_input")
    return context.con.table(name)


class DesignExecutor:
    """Execute a Design through snapshot-bound compiler layers and atomic publication."""

    def __init__(
        self,
        model: Any,
        design: Any,
        plan: Any,
        con: Any,
        *,
        namespace: str,
        dataset_definition: Any = None,
        output_root: Any = None,
        _output_owner: RuntimeOwner | None = None,
    ) -> None:
        from terrine.compile.layers import LayerKey
        from terrine.runtime.backends.duckdb import DuckDBBackend
        from terrine.spec.validate import resolve_unit

        self._model = model
        from terrine.runtime.planner import admit_execution

        admit_execution(plan, namespace=namespace)
        self.design = resolve_unit(design, model)
        self._plan = plan
        self._anchor_key: LayerKey | None = None
        self._backend = DuckDBBackend(con, namespace=namespace)
        self._frame = (
            dataset_definition.build(model)
            if dataset_definition is not None
            else design.build(model)
        )
        owner = _output_owner
        if output_root is None:
            owner = owner or RuntimeOwner.from_connection(con)
            output_root = owner.snapshot_root / _owner_output_directory(
                owner.reference, namespace, plan.definition.fingerprint
            )
        self._output_root = output_root
        self._output_owner = None if owner is None else owner.reference
        self._output_namespace = namespace

    def run_snapshot_task(self, context: Any, task: Any, dependencies: Any):
        import pyarrow as pa

        from terrine.compile.layers import build_layer, plan_layers
        from terrine.data import MaterializedFrame, Provenance

        output_root = self._output_root / _task_key(task.task_id)
        run_id = _OUTPUT_RUN.get()
        binding = (
            None
            if run_id is None or self._output_owner is None
            else _output_binding(self._output_owner, self._output_namespace, run_id, task.task_id)
        )

        if task.layer not in {"anchor", "frame"}:
            raise ValueError(f"unsupported runtime task layer: {task.layer}")
        execution_model = self._execution_model(context)
        if self._anchor_key is None and (task.layer == "anchor" or dependencies):
            key = plan_layers(self.design, execution_model).keys[0]
            self._anchor_key = replace(key, snapshot_id=self._plan.snapshot_id)
        if task.layer == "anchor":
            key = self._anchor_key
            assert key is not None
            relation = build_layer(
                self.design, execution_model, key, relation_resolver=context.resolve
            )
            context.admit(relation)
            reader = context.to_arrow_batches(relation, step="unit and t0 rows", chunk_size=65_536)
            return ArrowOutput.write(reader, root=output_root, binding=binding)

        from terrine.runtime.materialize import compose_runtime_frame

        persisted = {}
        name = None
        if dependencies:
            key = self._anchor_key
            assert key is not None
            (arrow,) = dependencies.values()
            name = f"_terrine_runtime_layer_{uuid.uuid4().hex}"
            persisted[key] = _restore_persisted_layer(context, arrow, name)
        spooled = None
        try:
            compiled = compose_runtime_frame(
                self.design,
                execution_model,
                persisted=persisted,
                budget=self._plan.budget,
                admit=context.admit,
            )
            import terrine.compile.provenance as _provenance
            from terrine.compile.columns import expression_policy
            from terrine.data import SamplingMeta
            from terrine.execution.gates import GatedStream, gate_totals, gated_output
            from terrine.spec.anchors import FixedDate
            from terrine.spec.sequence import EventSequence
            from terrine.spec.state_panel import StatePanel
            from terrine.spec.trajectory import CohortSpec, LifeTable, TimeToEvent

            excluded_counts = {}
            if self._frame._training_view is not None:
                from terrine.frame import _excluded_label_counts

                if self._frame._training_view.incomplete_labels == "drop":
                    excluded_counts = _excluded_label_counts(
                        compiled,
                        self._frame._training_view,
                        partial(context.execute, step="excluded label counts"),
                    )
            compiled = self._frame._active_compiled(compiled)
            context.admit(*compiled.reads())
            # Composition ran the whole check schedule; the output statement carries
            # only the eligibility summary, read before any row leaves.
            reader = GatedStream(
                context.to_arrow_batches(
                    gated_output(compiled.table, compiled.audit_table, []),
                    step="dataset rows",
                    chunk_size=65_536,
                ),
                [],
                compiled.table.columns,
                lambda: context.execute(
                    gate_totals(compiled.audit_table, []), step="eligibility summary"
                ),
            )
            summary = reader.resolve()

            table = self._frame._normalize_output(pa.Table.from_batches([], schema=reader.schema))
            table, _ = self._frame._split_output(table, compiled)
            view = self._frame._training_view
            if view is not None and view.split is not None:
                source_reader = reader

                def split_batches():
                    try:
                        for batch in source_reader:
                            normalized = self._frame._normalize_output(
                                pa.Table.from_batches([batch])
                            )
                            normalized, counts = self._frame._split_output(normalized, compiled)
                            for reason, count in counts.items():
                                excluded_counts[reason] = excluded_counts.get(reason, 0) + count
                            yield from normalized.cast(table.schema).to_batches()
                    finally:
                        source_reader.close()

                spooled = ArrowOutput.write(
                    pa.RecordBatchReader.from_batches(table.schema, split_batches()),
                    root=output_root,
                    budget=self._plan.budget,
                )
                reader = spooled.open()
            panel = _provenance.panel_metadata(self.design, self._model)
            calendar_comparison = _provenance.calendar_comparison_metadata(self.design, self._model)
            if isinstance(self.design.shape, StatePanel):
                shape = "state_panel"
            elif isinstance(self.design.shape, EventSequence):
                shape = "event_sequence"
            elif calendar_comparison is not None:
                shape = "calendar_comparison"
            elif panel is not None:
                shape = panel.shape
            elif isinstance(self.design.shape, CohortSpec):
                shape = "ltv"
            elif isinstance(self.design.shape, LifeTable):
                shape = "life_table"
            elif isinstance(self.design.shape, TimeToEvent):
                shape = "time_to_event"
            else:
                shape = self.design.shape if isinstance(self.design.shape, str) else "cross_section"

            treatment = self.design.treatment
            treatment_column = compiled.roles.treatment
            baseline_binary = (
                treatment is not None
                and treatment_column is not None
                and isinstance(self.design.anchor, FixedDate)
                and self.design.shape == "cross_section"
                and treatment.at.seconds == 0
                and treatment.known_at_t0
                and pa.types.is_boolean(table.schema.field(treatment_column).type)
            )
            table = self._frame._winsorize_output(table)
            metadata = MaterializedFrame(
                table=table,
                roles=compiled.roles,
                columns=compiled.columns,
                provenance=Provenance(
                    execution_revision=self._plan.definition.execution_revision,
                    feature_cutoffs=compiled.feature_cutoffs,
                    eligibility_cutoffs=compiled.eligibility_cutoffs,
                    eligibility_summary=summary,
                    design_hash=self.design.spec_hash,
                    model_hash=self._model.model_hash,
                    source_generations=context.snapshot.source_generations,
                    execution_snapshot=context.snapshot,
                    state_panel=_provenance.state_panel_metadata(self.design, self._model),
                    shape=shape,
                    treatment_design="baseline_binary" if baseline_binary else None,
                    engine_name=context.snapshot.backend,
                    dialect=expression_policy(self._model),
                    engine_status=self._model._engine.status,
                    treatment_knowledge=(
                        "retrospective_effective_time" if treatment is not None else None
                    ),
                    treatment_known_at_t0=treatment.known_at_t0 if treatment is not None else False,
                    expression_timings=compiled.expression_timings,
                    sequence_meta=compiled.sequence_meta,
                    panel=panel,
                    sampling=(
                        SamplingMeta(
                            strata=self.design.sample.strata,
                            controls_per_treated=self.design.sample.controls_per_treated,
                            seed=self.design.sample.seed,
                        )
                        if self.design.sample is not None
                        else None
                    ),
                    calendar_comparison=calendar_comparison,
                    administrative_cutoff=self.design.administrative_cutoff,
                ),
            )
            metadata = (
                MaterializedFrame(
                    table=metadata.table,
                    roles=metadata.roles,
                    columns=metadata.columns,
                    provenance=self._frame._view_provenance(metadata.provenance, excluded_counts),
                )
                .to_pyarrow()
                .schema
            )

            def batches():
                try:
                    for batch in reader:
                        normalized = self._frame._normalize_output(pa.Table.from_batches([batch]))
                        normalized = self._frame._winsorize_output(normalized)
                        yield from normalized.select(metadata.names).cast(metadata).to_batches()
                finally:
                    reader.close()

            return ArrowOutput.write(
                pa.RecordBatchReader.from_batches(metadata, batches()),
                root=output_root,
                budget=self._plan.budget,
                binding=binding,
            )
        finally:
            if spooled is not None:
                spooled.path.unlink(missing_ok=True)
            if name is not None:
                context.con.drop_table(name, force=True)

    @metadata_operation()
    def _execution_model(self, context: Any):
        from terrine.spec.validate import validate_design

        required_sources = set(validate_design(self.design, self._model).required_sources)
        return self._model._for_execution(
            context, source_names=required_sources, unit_name=self.design.unit
        )

    def publish(self, plan: Any, outputs: Any, lease: Any, run_id: str):
        from terrine.runtime.backends.base import StagedGeneration

        if not plan.tasks:
            return self._backend.reuse_generation(
                plan.dataset,
                expected_manifest=plan.expected_base_manifest,
                lease=lease,
                run_id=run_id,
                execution_revision=plan.definition.execution_revision,
            )

        with ExitStack() as streams:
            stage = StagedGeneration(
                plan.dataset,
                f"generation-{run_id}",
                {
                    key: streams.enter_context(output.open())
                    if isinstance(output, ArrowOutput)
                    else output
                    for key, output in outputs.items()
                },
                run_id=run_id,
                snapshot_id=plan.snapshot_id,
                execution_revision=plan.definition.execution_revision,
            )
            return self._backend.publish_generation(
                stage, expected_manifest=plan.expected_base_manifest, lease=lease
            )


def open_published_frame(receipt: RunReceipt, *, con: Any, namespace: str):
    """Read metadata-preserving Arrow output from the exact published run generation."""
    import pyarrow as pa

    if not isinstance(receipt, RunReceipt) or receipt.state != "succeeded":
        raise ValueError("a succeeded run receipt is required")
    if receipt.published_generation is None:
        raise ValueError("run receipt has no published generation")
    store = RuntimeStore(con, namespace=namespace)
    check_runtime_schema(con, namespace)
    schema = store._schema
    run = con.execute(
        f"SELECT dataset,state,published_generation FROM {schema}.runtime_runs WHERE run_id=?",
        [receipt.run_id],
    ).fetchone()
    if run is None or run[1] != "succeeded" or run[2] != receipt.published_generation:
        raise ValueError("run receipt does not match authoritative runtime state")
    publication = con.execute(
        f"SELECT dataset,generation,version FROM {schema}.runtime_run_publications WHERE run_id=?",
        [receipt.run_id],
    ).fetchone()
    if publication is None or (publication[0], publication[1]) != (run[0], run[2]):
        raise ValueError("run has no matching durable publication receipt")
    partitions = con.execute(
        f"SELECT p.partition FROM {schema}.runtime_run_results p "
        f"JOIN {schema}.runtime_partitions r ON r.partition=p.partition "
        "WHERE p.run_id=? AND r.dataset=? AND r.generation=? ORDER BY p.partition",
        [receipt.run_id, run[0], run[2]],
    ).fetchall()
    if not partitions:
        raise ValueError("published generation has no retained partitions")
    from terrine.data import MaterializedFrame
    from terrine.runtime.backends.base import PublicationReceipt
    from terrine.runtime.backends.duckdb import DuckDBBackend

    publication_receipt = PublicationReceipt(
        run[0], run[2], publication[2], tuple(item[0] for item in partitions)
    )
    backend = DuckDBBackend(con, namespace=namespace)
    frames = [
        MaterializedFrame.from_arrow(backend.read_partition(publication_receipt, partition[0]))
        for partition in partitions
    ]
    first = frames[0]
    if any(
        frame.roles != first.roles
        or frame.columns != first.columns
        or frame.provenance != first.provenance
        for frame in frames[1:]
    ):
        raise ValueError("published Arrow partitions do not share one Frame metadata contract")
    table = pa.concat_tables([frame.table for frame in frames])
    return MaterializedFrame(
        table=table, roles=first.roles, columns=first.columns, provenance=first.provenance
    )
