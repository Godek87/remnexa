"""BrainFault — канонический отказ границы Brain Fabric.

Отказ никогда не бывает «тихим»: любое отклонение на границе порождает
структурированный ``BrainFault`` и исключение ``FaultError``.
"""

from datetime import UTC, datetime
from typing import Literal, NoReturn

from pydantic import AwareDatetime, BaseModel, ConfigDict

type FaultType = Literal[
    "memory.invalid",
    "memory.denied",
    "memory.conflict",
    "memory.limit",
    "memory.unavailable",
    "world.invalid",
    "world.denied",
    "world.unsupported",
    "world.missing",
    "world.backend_invalid",
    "world.epoch_mismatch",
    "metamodel.invalid",
    "metamodel.conflict",
    "metamodel.unevaluated",
    "metamodel.not_qualified",
    "metamodel.unavailable",
    "metamodel.extra_missing",
    "context.missing_tenant",
    "event.invalid",
    "transport.unavailable",
    "cdc.unavailable",
    "cdc.invalid_source",
    "cdc.schema_changed",
    "cdc.snapshot_limit",
    "cdc.invalid_event",
    "transport.extra_missing",
    "transport.invalid",
    "transport.id_conflict",
    "transport.stale_delivery",
    "transport.denied",
    "event.unknown_version",
    "command.invalid",
    "provenance.missing",
    "scope.missing_tenant",
    "scope.escalation_denied",
    "audit.immutable_violation",
    "policy.decision_missing",
    "run.definition_invalid",
    "run.unknown_id",
    "source.not_registered",
    "source.mode_violation",
    "epoch.missing",
    "epoch.immutable_violation",
    "dataset.epoch_not_current",
    "dataset.manifest_mismatch",
    "dataset.duplicate",
    "projection.unknown_type",
    "projection.not_canonical",
    "projection.deleted_unsupported",
    "vector.provenance_missing",
    "vector.policy_not_evaluated",
    "vector.model_unregistered",
    "vector.strategy_unregistered",
    "vector_backend.unknown_backend",
    "vector_backend.capability_unsupported",
    "vector_backend.metric_mismatch",
    "vector_id.mapping_missing",
    "vector_id.reverse_unresolved",
    "search.query_model_mismatch",
    "search.result_unresolved",
    "search.provider_unavailable",
    "search.epoch_unresolved",
    "revectorization.reason_missing",
    "revectorization.detector_unresolved",
    "revectorization.replay_epoch_missing",
    "revectorization.publish_conflict",
    "ingestion.unsupported_format",
    "ingestion.checksum_mismatch",
    "ml.model.unversioned",
    "ml.training.latest_forbidden",
    "ml.training.random_split_forbidden",
    "ml.training.entity_df_misaligned",
    "ml.lifecycle.illegal_transition",
    "ml.health.autonomy_not_disabled",
    "ml.health.reference_unpinned",
    "ml.health.insufficient_observations",
    "ml.health.unknown_family",
    "ml.backend.not_registered",
    "ml.backend.duplicate",
    "ml.backend.extra_missing",
    "ml.backend.invalid_schema",
    "ml.backend.version_mismatch",
    "ml.onnx.unsupported_model",
    "ml.onnx.parity_failed",
    "ml.feature.transformation_unversioned",
    "ml.feature.invalid_ref",
    "ml.feature.backend_unavailable",
    "ml.inference.not_found",
    "ml.inference.invalid_input",
    "ml.inference.unavailable",
    "ml.inference.denied",
    "ml.inference.unhealthy",
    "ml.inference.request_conflict",
    "ml.inference.invalid_backend",
    "ml.registry.reproducibility_required",
    "ml.registry.artifact_overwrite",
    "ml.registry.checksum_mismatch",
    "ml.registry.promotion_without_evaluation",
    "ml.registry.latest_forbidden",
    "ml.registry.version_conflict",
    "ml.evaluation.unknown_family",
    "ml.evaluation.dataset_unpinned",
    "ml.evaluation.train_leakage",
    "ml.evaluation.outcome_mismatch",
    "approval.invalid",
    "approval.not_found",
    "approval.conflict",
    "approval.denied",
    "approval.policy_denied",
    "approval.not_required",
    "approval.expired",
    "approval.revoked",
    "approval.unavailable",
    "approval.extra_missing",
    "operation_case.invalid",
    "operation_case.not_found",
    "operation_case.conflict",
    "operation_case.denied",
    "operation_case.unavailable",
    "operation_case.extra_missing",
    "action.not_found",
    "action.conflict",
    "action.invalid_input",
    "action.invalid_schema",
    "action.denied",
    "action.unavailable",
    "action.extra_missing",
    "action.invalid_state",
    "ml.dist.invalid_resources",
    "ml.dist.worker_failed",
    "ml.hpo.invalid_space",
    "ml.hpo.no_successful_trial",
    "ml.discovery.unknown_extractor",
    "ml.discovery.corpus_overlap",
    "identity.unknown_permission",
    "identity.unknown_principal",
    "discovery.proposal_empty",
    "discovery.review_incomplete",
    "discovery.review_denied",
    "discovery.unknown_ref",
]


class BrainFault(BaseModel):
    """Структурированный отказ границы.

    Иммутабелен; сериализуется в аудит и события отказов без потерь.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    type: FaultType
    message: str
    occurred_at: AwareDatetime


class FaultError(Exception):
    """Исключение, несущее ``BrainFault`` через границу вызова.

    Возбуждается валидаторами и слоями записи; вызывающий код обязан либо
    записать fault в аудит, либо преобразовать его в событие отказа.
    """

    def __init__(self, fault: BrainFault) -> None:
        """Сохраняет fault и формирует сообщение исключения из его полей."""
        super().__init__(f"{fault.type}: {fault.message}")
        self.fault = fault


def new_fault(fault_type: FaultType, message: str) -> BrainFault:
    """Создаёт fault, датированный текущим моментом UTC."""
    return BrainFault(type=fault_type, message=message, occurred_at=datetime.now(UTC))


def raise_fault(fault_type: FaultType, message: str) -> NoReturn:
    """Возбуждает ``FaultError`` с fault, датированным текущим моментом UTC.

    Raises:
        FaultError: всегда; функция существует ради единообразного создания
            fault на границах.
    """
    raise FaultError(new_fault(fault_type, message))
