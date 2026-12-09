from typing import TYPE_CHECKING, assert_type

import pytest
from brain_data.application.search_result import (
    SearchQuery,
    SearchResponse,
    SearchResult,
    SourceRecordRef,
)
from brain_data.domain.vectorization import VectorSourceVersion
from brain_fabric.domain.fault import FaultError

from brain_memory.infrastructure.search import BrainSearch, SearchMemoryAdapter
from tests.support import Harness

if TYPE_CHECKING:
    from pathlib import Path

    from brain_data.application.search_service import SearchService
    from brain_fabric.domain.context import BrainContext


def _existing_port(service: SearchService) -> BrainSearch:
    port: BrainSearch = service
    return port


class Search:
    def __init__(self, h: Harness) -> None:
        self.h = h
        self.foreign = False
        self.query: SearchQuery | None = None

    def search(self, query: SearchQuery, context: BrainContext) -> SearchResponse:
        assert context == self.h.context
        self.query = query
        results = tuple(
            SearchResult(
                score=1,
                entity_id=identifier,
                source_record_ref=SourceRecordRef(
                    system="brain-memory",
                    database="fabric",
                    table="brain_memory_state_v1",
                    primary_key={
                        "namespace_key": self.h.namespace.key,
                        "record_id": identifier,
                    },
                ),
                source_version=VectorSourceVersion(snapshot_id="epoch-42"),
                access_scope="foreign"
                if self.foreign
                else self.h.namespace.scope.tenant_id,
                lineage=("memory-v1",),
                index_version="index-1",
                provider="lexical",
                degraded=True,
            )
            for identifier in ("a", "missing")
        )
        return SearchResponse(
            results=results, provider="lexical", degraded=True, index_version="index-1"
        )


def test_m09_search_adapter(tmp_path: Path) -> None:
    h = Harness(tmp_path)
    h.capture(h.draft("a"))
    search = Search(h)
    port: BrainSearch = search
    assert_type(port, BrainSearch)
    adapter = SearchMemoryAdapter(port, h.service)
    result = adapter.recall(h.context, h.namespace, h.query(), text="location")
    assert [r.draft.id for r in result.entries] == ["a"]
    assert result.search_provider == "lexical" and result.degraded
    assert result.search_index_version == "index-1"
    assert search.query and search.query.as_of_epoch == "epoch-42"
    h.capture(h.draft("b", content="corrected", supersedes=("a",)))
    latest = adapter.recall(h.context, h.namespace, h.query(), text="location")
    assert [r.draft.id for r in latest.entries] == ["b"]
    h.service.forget(h.context, h.namespace, "b")
    assert not adapter.recall(
        h.context, h.namespace, h.query(), text="location"
    ).entries
    search.foreign = True
    with pytest.raises(FaultError):
        adapter.recall(h.context, h.namespace, h.query(), text="location")
