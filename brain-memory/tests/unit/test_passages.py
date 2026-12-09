from brain_memory.domain.passages import (
    BlockKind,
    ChunkerParams,
    block_hash,
    blockize,
    extraction_input_hash,
    pack,
    sectionize,
)

DOC = """Intro line.

# Contract

Preamble of the contract.

## Payment

Pay within 30 days.

- item one
- item two

## Termination

Either party may terminate.

| a | b |
|---|---|
| 1 | 2 |

# Appendix

Notes.
"""


def test_blocks_slice_text_exactly_and_hash_ignores_reflow() -> None:
    blocks = blockize(DOC)
    kinds = [block.kind for block in blocks]
    assert kinds.count(BlockKind.HEADING) == 4
    assert BlockKind.TABLE in kinds
    assert kinds.count(BlockKind.LIST_ITEM) == 2
    for block in blocks:
        assert DOC[block.start : block.end].strip() == DOC[block.start : block.end]
        assert block.block_hash == block_hash(DOC[block.start : block.end])
    assert block_hash("one\ntwo") == block_hash("one   two")


def test_sections_nest_by_heading_level() -> None:
    sections = sectionize(blockize(DOC))
    by_title = {section.title: section.path for section in sections}
    assert by_title == {
        None: "0",
        "Contract": "0.1",
        "Payment": "0.1.1",
        "Termination": "0.1.2",
        "Appendix": "0.2",
    }


def test_every_block_packed_once_and_chunks_stay_in_one_section() -> None:
    blocks = blockize(DOC)
    sections = sectionize(blocks)
    chunks = pack(blocks, sections, DOC)
    covered = [
        ordinal
        for chunk in chunks
        for ordinal in range(chunk.block_start, chunk.block_end + 1)
    ]
    assert sorted(covered) == [block.ordinal for block in blocks]
    spans = {s.path: (s.block_start, s.block_end) for s in sections}
    for chunk in chunks:
        start, end = spans[chunk.section_path]
        assert start <= chunk.block_start <= chunk.block_end <= end


def test_edit_in_one_section_keeps_other_chunk_identities() -> None:
    edited = DOC.replace("Pay within 30 days.", "Pay within 45 days, net.")
    before = pack(blockize(DOC), sectionize(blockize(DOC)), DOC)
    after = pack(blockize(edited), sectionize(blockize(edited)), edited)
    changed = {c.content_hash for c in before} ^ {c.content_hash for c in after}
    assert len(changed) == 2  # only the Payment chunk, old and new
    untouched = {c.section_path for c in before if c.section_path != "0.1.1"}
    assert {c.content_hash for c in before if c.section_path in untouched} == {
        c.content_hash for c in after if c.section_path in untouched
    }


def test_budget_splits_long_sections_without_cutting_blocks() -> None:
    text = "\n\n".join(f"Paragraph {i} " + "word " * 30 for i in range(12))
    blocks = blockize(text)
    params = ChunkerParams(token_budget=80, anchor_modulus=10**9)
    chunks = pack(blocks, sectionize(blocks), text, params)
    assert len(chunks) > 1
    assert all(
        chunk.token_count <= 80 or chunk.block_start == chunk.block_end
        for chunk in chunks
    )
    assert params.version().endswith(":b80-m1000000000-g200")


def test_extraction_key_separates_previous_and_next_neighbours() -> None:
    def key(neighbours: tuple[str, str]) -> str:
        return extraction_input_hash(
            own_block_hashes=("a",),
            neighbor_block_hashes=neighbours,
            header_facts=("t",),
            extractor_version="x1",
        )

    previous_only = key(("n", ""))
    next_only = key(("", "n"))
    assert previous_only != next_only


def test_empty_document_has_no_sections_or_chunks() -> None:
    assert sectionize(blockize("")) == ()
    assert pack((), (), "") == ()
