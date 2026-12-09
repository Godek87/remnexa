"""Two-step claim extraction contracts: Selection, Claimify and the decision ledger.

The model proposes; deterministic gates decide. Every Selection keep ends as
an accepted claim or a ledger rejection, so nothing disappears silently.
Mechanism adapted from RememberStack (Apache-2.0); see ``third_party/NOTICE.md``.
"""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field

from brain_memory.domain.models import MemoryModel

type SelectionOutcome = Literal[
    "keep",
    "keep_flagged",
    "drop_opinion",
    "drop_advice",
    "drop_hypothetical",
    "drop_generic",
    "drop_question",
    "drop_intro",
    "drop_no_info",
    "drop_ambiguous",
    "drop_boilerplate",
]
type IsoDate = Annotated[str, Field(pattern=r"^\d{4}(-\d{2}(-\d{2})?)?$")]
type Span = tuple[int, int]
type LedgerKind = Literal[
    "selection_keep",
    "selection_drop",
    "selection_span_not_in_target",
    "claim_accepted",
    "grounding_rejected",
    "outside_kept",
]


class SelectionCandidate(MemoryModel):
    """One statement of the target with a verbatim span and its outcome."""

    source_span: str = Field(min_length=1, max_length=1000)
    outcome: SelectionOutcome


class SelectionResult(MemoryModel):
    """Selection answer: which target statements deserve claims."""

    candidates: tuple[SelectionCandidate, ...] = Field(max_length=40)


class ClaimDraft(MemoryModel):
    """Model-proposed standalone claim; untrusted until grounded."""

    claim: str = Field(min_length=1, max_length=600)
    quotes: tuple[str, ...] = Field(min_length=1, max_length=4)
    attributed: bool = False
    valid_from: IsoDate | None = None
    valid_until: IsoDate | None = None


class ClaimifyResult(MemoryModel):
    """Claimify answer: standalone claims for the kept statements."""

    claims: tuple[ClaimDraft, ...] = Field(max_length=40)


class ExtractionBundle(MemoryModel):
    """Everything one extraction may see: header facts and same-section text."""

    header: tuple[str, ...] = ()
    previous: str = ""
    target: str = Field(min_length=1)
    next: str = ""

    def render(self) -> str:
        """Labelled plain text; labels are structure, never source evidence."""
        parts = [f"HEADER: {' | '.join(self.header)}"] if self.header else []
        if self.previous:
            parts.append(f"PREVIOUS:\n{self.previous}")
        parts.append(f"TARGET:\n{self.target}")
        if self.next:
            parts.append(f"NEXT:\n{self.next}")
        return "\n\n".join(parts)


class LedgerEntry(MemoryModel):
    """Append-only reason for every keep, drop, acceptance and rejection."""

    kind: LedgerKind
    outcome: str = Field(min_length=1, max_length=64)
    detail: tuple[str, ...] = ()


class ExtractedClaim(MemoryModel):
    """Accepted claim; spans are relative to its chunk start."""

    text: str = Field(min_length=1)
    spans: tuple[Span, ...] = Field(min_length=1)
    attributed: bool
    valid_from: IsoDate | None = None
    valid_until: IsoDate | None = None


class ChunkExtraction(MemoryModel):
    """Extraction outcome of one chunk, reusable by its input hash."""

    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    chunk_ordinal: int = Field(ge=0)
    chunk_start: int = Field(ge=0)
    claims: tuple[ExtractedClaim, ...]
    ledger: tuple[LedgerEntry, ...]
    reused: bool = False

    def absolute_spans(self, claim: ExtractedClaim) -> tuple[Span, ...]:
        """Document offsets of a claim's quotes."""
        return tuple(
            (self.chunk_start + start, self.chunk_start + end)
            for start, end in claim.spans
        )


class ExtractionReport(MemoryModel):
    """Whole-document extraction with exact model-call accounting."""

    extractor_version: str
    chunks: tuple[ChunkExtraction, ...]
    model_calls: int = Field(ge=0)
    reused_chunks: int = Field(ge=0)


class DocumentClaim(MemoryModel):
    """Accepted claim of one document version with absolute document spans."""

    document_id: str = Field(min_length=1, max_length=256)
    ordinal: int = Field(ge=0)
    text: str = Field(min_length=1)
    spans: tuple[Span, ...] = Field(min_length=1)
    attributed: bool
    valid_from: IsoDate | None = None
    valid_until: IsoDate | None = None
    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    extractor_version: str


def document_claims(
    document_id: str, report: ExtractionReport
) -> tuple[DocumentClaim, ...]:
    """Flatten a report into ordered claims with absolute spans."""
    found: list[DocumentClaim] = []
    for chunk in report.chunks:
        for claim in chunk.claims:
            found.append(
                DocumentClaim(
                    document_id=document_id,
                    ordinal=len(found),
                    text=claim.text,
                    spans=chunk.absolute_spans(claim),
                    attributed=claim.attributed,
                    valid_from=claim.valid_from,
                    valid_until=claim.valid_until,
                    input_hash=chunk.input_hash,
                    extractor_version=report.extractor_version,
                )
            )
    return tuple(found)
