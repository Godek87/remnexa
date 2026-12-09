"""Доменные модели brain-data: источник, схема, epoch, датасет (CH-007/008/010)."""

from brain_data.domain.dataset import (
    DataProductManifest,
    DatasetArtifact,
    DatasetSelector,
    VersionDiff,
    compare_versions,
)
from brain_data.domain.document import (
    DocumentArtifact,
    DocumentMediaType,
    document_checksum,
)
from brain_data.domain.epoch import (
    EnterpriseEpoch,
    EpochAccuracy,
    EpochClass,
    EpochKind,
    EpochPosition,
    derive_epoch_class,
)
from brain_data.domain.projection import (
    DataDelta,
    ProjectionArtifact,
    ProjectionSpec,
    ProjectionType,
    ValidationResult,
)
from brain_data.domain.revectorization import (
    TRIGGER_TYPES,
    TriggerType,
    revectorization_entity_id,
)
from brain_data.domain.schema_artifact import (
    ColumnInfo,
    SchemaArtifact,
    TableSchema,
)
from brain_data.domain.source import (
    AccessMode,
    SourceManifest,
    SourceStatus,
    SourceType,
)
from brain_data.domain.vectorization import (
    ChunkingStrategyRef,
    EmbeddingModelRef,
    ExecutionMode,
    VectorEmbedding,
    VectorizationRequest,
    VectorProjectionArtifact,
    VectorRecord,
    VectorSource,
    VectorSourceVersion,
    VectorTransformation,
)

__all__ = [
    "TRIGGER_TYPES",
    "AccessMode",
    "ChunkingStrategyRef",
    "ColumnInfo",
    "DataDelta",
    "DataProductManifest",
    "DatasetArtifact",
    "DatasetSelector",
    "DocumentArtifact",
    "DocumentMediaType",
    "EmbeddingModelRef",
    "EnterpriseEpoch",
    "EpochAccuracy",
    "EpochClass",
    "EpochKind",
    "EpochPosition",
    "ExecutionMode",
    "ProjectionArtifact",
    "ProjectionSpec",
    "ProjectionType",
    "SchemaArtifact",
    "SourceManifest",
    "SourceStatus",
    "SourceType",
    "TableSchema",
    "TriggerType",
    "ValidationResult",
    "VectorEmbedding",
    "VectorProjectionArtifact",
    "VectorRecord",
    "VectorSource",
    "VectorSourceVersion",
    "VectorTransformation",
    "VectorizationRequest",
    "VersionDiff",
    "compare_versions",
    "derive_epoch_class",
    "document_checksum",
    "require_vector_artifact",
    "revectorization_entity_id",
]
