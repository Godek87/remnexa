"""Selection → Claimify → grounding over deterministic chunks, with reuse.

A new version costs only its edit: a chunk whose ``extraction_input_hash`` is
already known reuses its claims and ledger without any model call.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Protocol

from brain_memory.domain.claims import (
    ChunkExtraction,
    ExtractedClaim,
    ExtractionBundle,
    ExtractionReport,
    LedgerEntry,
)
from brain_memory.domain.grounding import GroundedClaim, ground_claim
from brain_memory.domain.passages import (
    BlockKind,
    blockize,
    extraction_input_hash,
    pack,
    sectionize,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from brain_memory.domain.claims import (
        ClaimDraft,
        ClaimifyResult,
        DocumentClaim,
        SelectionResult,
        Span,
    )
    from brain_memory.domain.learning import ModelUsage
    from brain_memory.domain.passages import Block, Chunk, ChunkerParams
    from brain_memory.domain.work import WorkLease

EXTRACTOR_VERSION: Final = "bm-extract-1:selection-claimify:grounding-1"
NEIGHBOUR_CHARS: Final = 600


class ClaimModel(Protocol):
    """Model port for the two extraction steps; adapters own transport."""

    @property
    def version(self) -> str:
        """Adapter and model identity; part of the reuse key."""

    def select(self, bundle: ExtractionBundle) -> tuple[SelectionResult, ModelUsage]:
        """Choose target statements worth keeping."""

    def claimify(
        self, bundle: ExtractionBundle, kept: tuple[str, ...]
    ) -> tuple[ClaimifyResult, ModelUsage]:
        """Rewrite kept statements as standalone quoted claims."""


class ClaimRepository(Protocol):
    """Durable claim storage scoped to one namespace."""

    def lookup(self, keys: tuple[str, ...]) -> Mapping[str, ChunkExtraction]:
        """Known extractions for these input hashes."""

    def save(
        self,
        document_id: str,
        report: ExtractionReport,
        *,
        lease: WorkLease | None = None,
    ) -> tuple[DocumentClaim, ...]:
        """Store extractions and replace claims; a lease is completed atomically."""


class ClaimExtractor:
    """Deterministic orchestration; the model never decides acceptance."""

    def __init__(self, model: ClaimModel, params: ChunkerParams | None = None) -> None:
        """Bind the model port and optional chunker parameters."""
        self._model = model
        self._params = params

    @property
    def version(self) -> str:
        """Extractor generation including the bound model."""
        return f"{EXTRACTOR_VERSION}:{self._model.version}"

    def extract(
        self,
        markdown: str,
        *,
        header: tuple[str, ...] = (),
        known: Mapping[str, ChunkExtraction] | None = None,
    ) -> ExtractionReport:
        """Extract every chunk, reusing known input hashes without model calls."""
        blocks, chunks, keys = self._plan(markdown, header)
        cache = known or {}
        results: list[ChunkExtraction] = []
        calls = 0
        reused = 0
        for index, (chunk, key) in enumerate(zip(chunks, keys, strict=True)):
            previous = _same_section(chunks, index - 1, chunk)
            following = _same_section(chunks, index + 1, chunk)
            if key in cache:
                results.append(
                    cache[key].model_copy(
                        update={
                            "chunk_ordinal": chunk.ordinal,
                            "chunk_start": chunk.start,
                            "reused": True,
                        }
                    )
                )
                reused += 1
                continue
            if all(
                block.kind is BlockKind.HEADING
                for block in blocks[chunk.block_start : chunk.block_end + 1]
            ):
                continue  # headings alone assert nothing
            bundle = ExtractionBundle(
                header=header,
                previous=_text(markdown, previous)[-NEIGHBOUR_CHARS:],
                target=markdown[chunk.start : chunk.end],
                next=_text(markdown, following)[:NEIGHBOUR_CHARS],
            )
            extraction, used = self._chunk(bundle, key, chunk)
            calls += used
            results.append(extraction)
        return ExtractionReport(
            extractor_version=self.version,
            chunks=tuple(results),
            model_calls=calls,
            reused_chunks=reused,
        )

    def input_hashes(
        self, markdown: str, *, header: tuple[str, ...] = ()
    ) -> tuple[str, ...]:
        """Reuse keys of every chunk, computed without any model call."""
        return self._plan(markdown, header)[2]

    def _plan(
        self, markdown: str, header: tuple[str, ...]
    ) -> tuple[tuple[Block, ...], tuple[Chunk, ...], tuple[str, ...]]:
        blocks = blockize(markdown)
        chunks = pack(blocks, sectionize(blocks), markdown, self._params)
        keys: list[str] = []
        for index, chunk in enumerate(chunks):
            previous = _same_section(chunks, index - 1, chunk)
            following = _same_section(chunks, index + 1, chunk)
            keys.append(
                extraction_input_hash(
                    own_block_hashes=_hashes(blocks, chunk),
                    neighbor_block_hashes=(
                        "\n".join(_hashes(blocks, previous)) if previous else "",
                        "\n".join(_hashes(blocks, following)) if following else "",
                    ),
                    header_facts=header,
                    extractor_version=self.version,
                )
            )
        return blocks, chunks, tuple(keys)

    def _chunk(
        self, bundle: ExtractionBundle, key: str, chunk: Chunk
    ) -> tuple[ChunkExtraction, int]:
        selection, _ = self._model.select(bundle)
        ledger: list[LedgerEntry] = []
        kept: list[str] = []
        kept_ranges: list[Span] = []
        for candidate in selection.candidates:
            position = bundle.target.find(candidate.source_span)
            if position < 0:
                ledger.append(
                    LedgerEntry(
                        kind="selection_span_not_in_target",
                        outcome=candidate.outcome,
                        detail=(candidate.source_span[:200],),
                    )
                )
            elif candidate.outcome.startswith("keep"):
                kept.append(candidate.source_span)
                kept_ranges.append((position, position + len(candidate.source_span)))
                ledger.append(
                    LedgerEntry(kind="selection_keep", outcome=candidate.outcome)
                )
            else:
                ledger.append(
                    LedgerEntry(kind="selection_drop", outcome=candidate.outcome)
                )
        claims: list[ExtractedClaim] = []
        calls = 1
        if kept:
            claimified, _ = self._model.claimify(bundle, tuple(kept))
            calls += 1
            for draft in claimified.claims:
                accepted = _ground(draft, bundle, tuple(kept_ranges), ledger)
                if accepted is not None:
                    claims.append(accepted)
        return (
            ChunkExtraction(
                input_hash=key,
                chunk_ordinal=chunk.ordinal,
                chunk_start=chunk.start,
                claims=tuple(claims),
                ledger=tuple(ledger),
            ),
            calls,
        )


def _ground(
    draft: ClaimDraft,
    bundle: ExtractionBundle,
    kept_ranges: tuple[Span, ...],
    ledger: list[LedgerEntry],
) -> ExtractedClaim | None:
    times = tuple(value for value in (draft.valid_from, draft.valid_until) if value)
    result = ground_claim(
        claim=draft.claim,
        quotes=draft.quotes,
        target=bundle.target,
        target_offset=0,
        context=(*bundle.header, bundle.previous, bundle.next),
        own_time_strings=times,
    )
    if not isinstance(result, GroundedClaim):
        ledger.append(
            LedgerEntry(
                kind="grounding_rejected", outcome=result.gate, detail=result.detail
            )
        )
        return None
    origin_start, origin_end = result.spans[0]
    if not any(origin_start < end and start < origin_end for start, end in kept_ranges):
        ledger.append(
            LedgerEntry(kind="outside_kept", outcome="origin", detail=(draft.claim,))
        )
        return None
    ledger.append(LedgerEntry(kind="claim_accepted", outcome="grounded"))
    return ExtractedClaim(
        text=result.text,
        spans=result.spans,
        attributed=draft.attributed,
        valid_from=draft.valid_from,
        valid_until=draft.valid_until,
    )


def _same_section(chunks: tuple[Chunk, ...], index: int, chunk: Chunk) -> Chunk | None:
    if 0 <= index < len(chunks) and chunks[index].section_path == chunk.section_path:
        return chunks[index]
    return None


def _hashes(blocks: tuple[Block, ...], chunk: Chunk | None) -> tuple[str, ...]:
    if chunk is None:
        return ()
    return tuple(
        block.block_hash for block in blocks[chunk.block_start : chunk.block_end + 1]
    )


def _text(markdown: str, chunk: Chunk | None) -> str:
    return markdown[chunk.start : chunk.end] if chunk else ""


def extract_document(
    extractor: ClaimExtractor,
    repository: ClaimRepository,
    document_id: str,
    markdown: str,
    *,
    header: tuple[str, ...] = (),
    lease: WorkLease | None = None,
) -> tuple[ExtractionReport, tuple[DocumentClaim, ...]]:
    """Extract one document version paying only for chunks not yet stored."""
    known = repository.lookup(extractor.input_hashes(markdown, header=header))
    report = extractor.extract(markdown, header=header, known=known)
    return report, repository.save(document_id, report, lease=lease)
