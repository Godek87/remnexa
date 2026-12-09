from brain_memory.application.claim_extraction import ClaimExtractor
from brain_memory.domain.claims import (
    ClaimDraft,
    ClaimifyResult,
    ExtractionBundle,
    SelectionCandidate,
    SelectionResult,
)
from brain_memory.domain.learning import ModelUsage

USAGE = ModelUsage(
    model="fake", model_digest="d", input_tokens=1, output_tokens=1, elapsed_ms=1
)


class FakeModel:
    """Keeps the first sentence of every target; optionally invents a number."""

    def __init__(self, *, invent: bool = False) -> None:
        self.invent = invent
        self.calls: list[str] = []

    @property
    def version(self) -> str:
        return "fake-1"

    def select(self, bundle: ExtractionBundle) -> tuple[SelectionResult, ModelUsage]:
        paragraph = bundle.target.split("\n\n")[-1]
        self.calls.append("select:" + paragraph[:12])
        first = paragraph.split(". ")[0].strip().rstrip(".")
        candidates = [SelectionCandidate(source_span=first, outcome="keep")]
        if "maybe" in bundle.target:
            candidates.append(
                SelectionCandidate(source_span="maybe", outcome="drop_hypothetical")
            )
        return SelectionResult(candidates=tuple(candidates)), USAGE

    def claimify(
        self, bundle: ExtractionBundle, kept: tuple[str, ...]
    ) -> tuple[ClaimifyResult, ModelUsage]:
        self.calls.append("claimify:" + kept[0][:12])
        text = kept[0] + (" in 2031" if self.invent else "")
        return (
            ClaimifyResult(claims=(ClaimDraft(claim=text + ".", quotes=(kept[0],)),)),
            USAGE,
        )


def doc(payment: str) -> str:
    return (
        "# Contract\n\nAcme signs the contract with Dana.\n\n"
        f"## Payment\n\n{payment}\n\n"
        "## Termination\n\nEither party may terminate, maybe later.\n"
    )


def test_claims_are_grounded_with_document_spans_and_ledger() -> None:
    markdown = doc("Payment is due within 30 days.")
    report = ClaimExtractor(FakeModel()).extract(markdown)
    claims = [(chunk, claim) for chunk in report.chunks for claim in chunk.claims]
    assert [claim.text for _, claim in claims] == [
        "Acme signs the contract with Dana.",
        "Payment is due within 30 days.",
        "Either party may terminate, maybe later.",
    ]
    for chunk, claim in claims:
        ((start, end),) = chunk.absolute_spans(claim)
        assert claim.text.startswith(markdown[start:end])
    kinds = [entry.kind for chunk in report.chunks for entry in chunk.ledger]
    assert kinds.count("claim_accepted") == 3
    assert "selection_drop" in kinds
    assert report.model_calls == 6  # 3 content chunks x (select + claimify)


def test_invented_number_is_rejected_and_recorded() -> None:
    report = ClaimExtractor(FakeModel(invent=True)).extract(doc("Pay in 30 days."))
    assert all(not chunk.claims for chunk in report.chunks)
    rejected = [
        entry
        for chunk in report.chunks
        for entry in chunk.ledger
        if entry.kind == "grounding_rejected"
    ]
    assert rejected
    assert all(entry.detail == ("2031",) for entry in rejected)


def test_new_version_pays_only_for_the_edited_section() -> None:
    first_model = FakeModel()
    first = ClaimExtractor(first_model).extract(doc("Payment is due within 30 days."))
    known = {chunk.input_hash: chunk for chunk in first.chunks}
    second_model = FakeModel()
    second = ClaimExtractor(second_model).extract(
        doc("Payment is due within 45 days."), known=known
    )
    assert second_model.calls == [
        "select:Payment is d",
        "claimify:Payment is d",
    ]
    assert second.reused_chunks == len(second.chunks) - 1
    assert second.model_calls == 2
