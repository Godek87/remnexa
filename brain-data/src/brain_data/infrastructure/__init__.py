"""Infrastructure-слой brain-data: хранилища, коннекторы, секреты (CH-007).

Коннекторы источников (:class:`PostgresConnector`, :class:`MySQLConnector`,
:class:`FileConnector`, :class:`S3Connector`) реализуют порт
``SourceConnector``. Тяжёлые драйверы MySQL/S3/XLSX импортируются лениво внутри
адаптеров (optional-extras ``mysql``/``s3``/``files``) — импорт этого пакета
ядром их не тянет.
"""

from brain_data.infrastructure.dataset_catalog_store import (
    DATASET_CATALOG_SCHEMA_SQL,
    InMemoryDatasetCatalogStore,
    PostgresDatasetCatalogStore,
)
from brain_data.infrastructure.document_catalog_store import (
    DOCUMENT_CATALOG_SCHEMA_SQL,
    InMemoryDocumentCatalogStore,
    PostgresDocumentCatalogStore,
)
from brain_data.infrastructure.document_store import FileDocumentStore
from brain_data.infrastructure.epoch_position_providers import (
    FilePositionProvider,
    MySQLPositionProvider,
    PostgresPositionProvider,
    S3PositionProvider,
)
from brain_data.infrastructure.epoch_store import (
    EPOCH_SCHEMA_SQL,
    InMemoryEpochStore,
    PostgresEpochStore,
)
from brain_data.infrastructure.file_connector import FileConnector
from brain_data.infrastructure.in_memory_search import (
    InMemoryAllowedEntityResolver,
    InMemoryLexicalSearchProvider,
    InMemoryPublishedIndexPointer,
    InMemoryTombstoneRegistry,
    ModelRegistryQueryEmbedder,
    tombstone_dominates,
)
from brain_data.infrastructure.in_memory_vector_backend import InMemoryVectorBackend
from brain_data.infrastructure.in_memory_vector_writer import InMemoryVectorWriter
from brain_data.infrastructure.mysql_connector import MySQLConnector
from brain_data.infrastructure.parquet_writer import ParquetDatasetWriter
from brain_data.infrastructure.pg_lexical_provider import PgLexicalSearchProvider
from brain_data.infrastructure.pg_published_index_pointer import (
    PgPublishedIndexPointer,
)
from brain_data.infrastructure.pgvector_backend import PgVectorBackend
from brain_data.infrastructure.pgvector_writer import PgVectorWriter
from brain_data.infrastructure.postgres_connector import PostgresConnector
from brain_data.infrastructure.postgres_row_reader import PostgresRowReader
from brain_data.infrastructure.projection_row_state import (
    InMemoryProjectionRowState,
)
from brain_data.infrastructure.provenance_source_resolver import (
    BackendProvenanceLookup,
    ProvenanceSourceResolver,
    VectorProvenanceLookup,
)
from brain_data.infrastructure.qdrant_backend import QdrantBackend
from brain_data.infrastructure.s3_connector import S3Connector
from brain_data.infrastructure.secret_store import EnvSecretStore, FileSecretStore
from brain_data.infrastructure.source_store import InMemorySourceStore
from brain_data.infrastructure.sql_projection import (
    SqlProjection,
    resolve_source_row,
)
from brain_data.infrastructure.sql_vector_id_mapper import (
    VECTOR_ID_MAP_SCHEMA_SQL,
    InMemoryVectorIdMapper,
    SqlVectorIdMapper,
)
from brain_data.infrastructure.stub_embedding_model import StubEmbeddingModel
from brain_data.infrastructure.turbovec_backend import TurboVecBackend
from brain_data.infrastructure.vector_projection import (
    VectorProjection,
    resolve_vector_source_row,
)

__all__ = [
    "DATASET_CATALOG_SCHEMA_SQL",
    "DOCUMENT_CATALOG_SCHEMA_SQL",
    "EPOCH_SCHEMA_SQL",
    "VECTOR_ID_MAP_SCHEMA_SQL",
    "BackendProvenanceLookup",
    "EnvSecretStore",
    "FileConnector",
    "FileDocumentStore",
    "FilePositionProvider",
    "FileSecretStore",
    "InMemoryAllowedEntityResolver",
    "InMemoryDatasetCatalogStore",
    "InMemoryDocumentCatalogStore",
    "InMemoryEpochStore",
    "InMemoryLexicalSearchProvider",
    "InMemoryProjectionRowState",
    "InMemoryPublishedIndexPointer",
    "InMemorySourceStore",
    "InMemoryTombstoneRegistry",
    "InMemoryVectorBackend",
    "InMemoryVectorIdMapper",
    "InMemoryVectorWriter",
    "ModelRegistryQueryEmbedder",
    "MySQLConnector",
    "MySQLPositionProvider",
    "ParquetDatasetWriter",
    "PgLexicalSearchProvider",
    "PgPublishedIndexPointer",
    "PgVectorBackend",
    "PgVectorWriter",
    "PostgresConnector",
    "PostgresDatasetCatalogStore",
    "PostgresDocumentCatalogStore",
    "PostgresEpochStore",
    "PostgresPositionProvider",
    "PostgresRowReader",
    "ProvenanceSourceResolver",
    "QdrantBackend",
    "S3Connector",
    "S3PositionProvider",
    "SqlProjection",
    "SqlVectorIdMapper",
    "StubEmbeddingModel",
    "TurboVecBackend",
    "VectorProjection",
    "VectorProvenanceLookup",
    "resolve_source_row",
    "resolve_vector_source_row",
    "tombstone_dominates",
]
