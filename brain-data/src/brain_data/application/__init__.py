"""Application-слой brain-data: реестр, коннекторы, здоровье, epoch (CH-007/008)."""

from brain_data.application.connector import SourceConnector
from brain_data.application.dataset_catalog import (
    DatasetCatalogService,
    DatasetCatalogStore,
)
from brain_data.application.dataset_materializer import (
    CloneMaterializer,
    DatasetCatalog,
    DatasetMaterializer,
    DatasetWriter,
    RowRead,
    RowReader,
)
from brain_data.application.document_ingestor import (
    DOCUMENT_INGEST_OPERATION,
    DocumentCatalog,
    DocumentIngestor,
    DocumentStore,
    FetchedDocument,
    detect_media_type,
)
from brain_data.application.epoch import require_epoch
from brain_data.application.epoch_coordinator import (
    EpochCoordinator,
    EpochStore,
    PositionProvider,
)
from brain_data.application.health import SourceHealthMonitor, source_capability_name
from brain_data.application.index_version import IndexVersion
from brain_data.application.lexical_provider import LexicalSearchProvider
from brain_data.application.projection import (
    DataProjection,
    ProjectionTypeRegistry,
    ensure_canonical_source,
    ensure_no_unhandled_deletes,
)
from brain_data.application.registry import (
    AuditSink,
    Clock,
    SourceRegistry,
    SourceStore,
    cdc_only_operations,
)
from brain_data.application.revectorization_reason import (
    RevectorizationMode,
    RevectorizationReason,
    RevectorizationRequest,
)
from brain_data.application.revectorization_service import (
    EpochDatasetMaterializer,
    PublishedIndexPointerStore,
    RevectorizationBackend,
    RevectorizationService,
    TombstoneStore,
    VectorProjectionPort,
    revectorization_entity_id,
)
from brain_data.application.revectorization_trigger_registry import (
    FULL_REBUILD_TRIGGERS,
    REPLAY_TRIGGERS,
    RevectorizationTriggerRegistry,
)
from brain_data.application.search_result import (
    SearchProvider,
    SearchQuery,
    SearchResponse,
    SearchResult,
    SourceRecordRef,
)
from brain_data.application.search_service import (
    LEXICAL_SEARCH_CAPABILITY,
    VECTOR_SEARCH_CAPABILITY,
    AllowedEntityResolver,
    IndexVersionView,
    PublishedIndexPointer,
    QueryEmbedder,
    SearchService,
    TombstoneRegistry,
)
from brain_data.application.secrets import SecretStore
from brain_data.application.semantic_change_detector import (
    ChangeDecision,
    ProjectionRowState,
    RowStateSnapshot,
    SemanticChangeDetector,
)
from brain_data.application.source_resolver import (
    ResolvedSource,
    SourceRecordResolver,
)
from brain_data.application.vector_backend import (
    BackendCapabilities,
    BackendIdKind,
    DistanceMetric,
    SearchHit,
    VectorBackend,
    VectorBackendFactory,
    VectorBackendRegistry,
    ensure_capability,
)
from brain_data.application.vector_id_mapper import VectorIdMapper
from brain_data.application.vectorization import (
    ChunkingStrategyRegistry,
    DatasetRow,
    EmbeddingModel,
    EmbeddingModelRegistry,
    RowRepresentationStrategy,
    SchemaAwareRowEmbedding,
    VectorizationInput,
    VectorizationPipeline,
    VectorizationResult,
    VectorWriter,
    strategy_name_of,
)

__all__ = [
    "DOCUMENT_INGEST_OPERATION",
    "FULL_REBUILD_TRIGGERS",
    "LEXICAL_SEARCH_CAPABILITY",
    "REPLAY_TRIGGERS",
    "VECTOR_SEARCH_CAPABILITY",
    "AllowedEntityResolver",
    "AuditSink",
    "BackendCapabilities",
    "BackendIdKind",
    "ChangeDecision",
    "ChunkingStrategyRegistry",
    "Clock",
    "CloneMaterializer",
    "DataProjection",
    "DatasetCatalog",
    "DatasetCatalogService",
    "DatasetCatalogStore",
    "DatasetMaterializer",
    "DatasetRow",
    "DatasetWriter",
    "DistanceMetric",
    "DocumentCatalog",
    "DocumentIngestor",
    "DocumentStore",
    "EmbeddingModel",
    "EmbeddingModelRegistry",
    "EpochCoordinator",
    "EpochDatasetMaterializer",
    "EpochStore",
    "FetchedDocument",
    "IndexVersion",
    "IndexVersionView",
    "LexicalSearchProvider",
    "PositionProvider",
    "ProjectionRowState",
    "ProjectionTypeRegistry",
    "PublishedIndexPointer",
    "PublishedIndexPointerStore",
    "QueryEmbedder",
    "ResolvedSource",
    "RevectorizationBackend",
    "RevectorizationMode",
    "RevectorizationReason",
    "RevectorizationRequest",
    "RevectorizationService",
    "RevectorizationTriggerRegistry",
    "RowRead",
    "RowReader",
    "RowRepresentationStrategy",
    "RowStateSnapshot",
    "SchemaAwareRowEmbedding",
    "SearchHit",
    "SearchProvider",
    "SearchQuery",
    "SearchResponse",
    "SearchResult",
    "SearchService",
    "SecretStore",
    "SemanticChangeDetector",
    "SourceConnector",
    "SourceHealthMonitor",
    "SourceRecordRef",
    "SourceRecordResolver",
    "SourceRegistry",
    "SourceStore",
    "TombstoneRegistry",
    "TombstoneStore",
    "VectorBackend",
    "VectorBackendFactory",
    "VectorBackendRegistry",
    "VectorIdMapper",
    "VectorProjectionPort",
    "VectorWriter",
    "VectorizationInput",
    "VectorizationPipeline",
    "VectorizationResult",
    "cdc_only_operations",
    "detect_media_type",
    "ensure_canonical_source",
    "ensure_capability",
    "ensure_no_unhandled_deletes",
    "require_epoch",
    "revectorization_entity_id",
    "source_capability_name",
    "strategy_name_of",
]
