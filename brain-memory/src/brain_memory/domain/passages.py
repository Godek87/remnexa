"""Deterministic blocks, heading sections and anchor-stabilized chunks.

Adapted from RememberStack (Apache-2.0) ``core/blockizer.py`` and
``core/chunker.py``; see ``third_party/NOTICE.md``. Brain-specific changes:
sections come from a deterministic heading tree (no model fallback), typed
Brain contracts, and no storage or provider dependency.

Identity rules (a new version costs only its edit):
- ``block_hash`` is SHA-256 over normalized block text, so reflowing lines
  does not change identity;
- chunks are whole-block runs that never cross their deepest section, and a
  content anchor forces a boundary, so an edit re-packs at most up to the next
  anchor of the same section;
- no model output ever enters a hash.
"""

from __future__ import annotations

import hashlib
import unicodedata
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from markdown_it import MarkdownIt
from pydantic import Field

from brain_memory.domain.models import MemoryModel

if TYPE_CHECKING:
    from markdown_it.token import Token

BLOCKIZER_VERSION: Final = "bm-blocks-1:markdown-it-py-4:commonmark-tables"
CHUNKER_VERSION: Final = "bm-chunks-1:whitespace-tokens:anchored:heading-sections"
ROOT_PATH: Final = "0"

_ATOMIC: Final = {"table_open": "table_close", "blockquote_open": "blockquote_close"}
_LISTS: Final = frozenset({"bullet_list_open", "ordered_list_open"})


class BlockKind(StrEnum):
    """Structural kinds emitted by the blockizer."""

    PARAGRAPH = "paragraph"
    HEADING = "heading"
    TABLE = "table"
    LIST_ITEM = "list_item"
    CODE = "code"
    QUOTE = "quote"


class Block(MemoryModel):
    """One exact slice of the Markdown text with its content identity."""

    ordinal: int = Field(ge=0)
    kind: BlockKind
    start: int = Field(ge=0)
    end: int = Field(ge=0)
    block_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    heading_level: int | None = Field(default=None, ge=1, le=6)
    heading_title: str | None = None


class Section(MemoryModel):
    """A heading-delimited block range; ``path`` nests like ``0.2.1``."""

    path: str = Field(pattern=r"^0(\.[1-9][0-9]*)*$")
    level: int = Field(ge=0, le=6)
    title: str | None
    block_start: int = Field(ge=0)
    block_end: int = Field(ge=0)


class ChunkerParams(MemoryModel):
    """Packing parameters; starting points to measure, part of the version."""

    token_budget: int = Field(default=400, ge=1)
    anchor_modulus: int = Field(default=24, ge=1)
    anchor_min_gap_tokens: int = Field(default=200, ge=0)

    def version(self) -> str:
        """Full packing identity: algorithm plus every parameter value."""
        return (
            f"{CHUNKER_VERSION}:b{self.token_budget}"
            f"-m{self.anchor_modulus}-g{self.anchor_min_gap_tokens}"
        )


class Chunk(MemoryModel):
    """Non-overlapping run of whole blocks inside one deepest section."""

    ordinal: int = Field(ge=0)
    section_path: str
    block_start: int = Field(ge=0)
    block_end: int = Field(ge=0)
    start: int = Field(ge=0)
    end: int = Field(ge=0)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    token_count: int = Field(ge=0)


def normalized_text(raw: str) -> str:
    """Fixed order: join hard-wrapped lines, NFC, collapse whitespace."""
    joined = " ".join(line.strip() for line in raw.splitlines())
    return " ".join(unicodedata.normalize("NFC", joined).split())


def block_hash(raw: str) -> str:
    """Block identity: SHA-256 of the normalized text."""
    return hashlib.sha256(normalized_text(raw).encode()).hexdigest()


def count_tokens(text: str) -> int:
    """Pinned whitespace token counter (part of ``CHUNKER_VERSION``)."""
    return len(text.split())


def blockize(markdown: str) -> tuple[Block, ...]:
    """Split Markdown into CommonMark blocks whose offsets slice it exactly."""
    tokens = MarkdownIt("commonmark").enable("table").parse(markdown)
    lines = [0]
    for line in markdown.splitlines(keepends=True):
        lines.append(lines[-1] + len(line))
    blocks: list[Block] = []
    index = 0
    while index < len(tokens):
        consumed, block = _emit(tokens, index, markdown, lines, len(blocks))
        if block is not None:
            blocks.append(block)
        index += consumed
    return tuple(blocks)


def sectionize(blocks: tuple[Block, ...]) -> tuple[Section, ...]:
    """Deterministic heading tree; content before any heading belongs to root."""
    if not blocks:
        return ()
    last = blocks[-1].ordinal
    found: list[Section] = [
        Section(path=ROOT_PATH, level=0, title=None, block_start=0, block_end=last)
    ]
    stack: list[tuple[int, str, list[int]]] = [(0, ROOT_PATH, [0])]
    for block in blocks:
        if block.kind is not BlockKind.HEADING or block.heading_level is None:
            continue
        level = block.heading_level
        while stack[-1][0] >= level:
            stack.pop()
        parent = stack[-1]
        parent[2][0] += 1
        path = f"{parent[1]}.{parent[2][0]}"
        end = next(
            (
                other.ordinal - 1
                for other in blocks[block.ordinal + 1 :]
                if other.heading_level is not None and other.heading_level <= level
            ),
            last,
        )
        found.append(
            Section(
                path=path,
                level=level,
                title=block.heading_title,
                block_start=block.ordinal,
                block_end=end,
            )
        )
        stack.append((level, path, [0]))
    return tuple(found)


def pack(
    blocks: tuple[Block, ...],
    sections: tuple[Section, ...],
    markdown: str,
    params: ChunkerParams | None = None,
) -> tuple[Chunk, ...]:
    """Pack every block exactly once, deepest-owner run by run."""
    settings = params or ChunkerParams()
    chunks: list[Chunk] = []
    for section, first, last in _owner_runs(sections):
        run = tuple(block for block in blocks if first <= block.ordinal <= last)
        chunks.extend(_pack_run(section, run, markdown, settings, len(chunks)))
    return tuple(chunks)


def chunk_content_hash(block_hashes: tuple[str, ...]) -> str:
    """Chunk identity: SHA-256 over the ordered block hashes."""
    return hashlib.sha256("\n".join(block_hashes).encode()).hexdigest()


def extraction_input_hash(
    *,
    own_block_hashes: tuple[str, ...],
    neighbor_block_hashes: tuple[str, str],
    header_facts: tuple[str, ...],
    extractor_version: str,
) -> str:
    """Reuse key for extraction: stable inputs only, never model output.

    ``neighbor_block_hashes`` is (previous, next) inside the same section, with
    an empty string for an absent neighbour so the two cannot collide.
    """
    payload = "\x1e".join(
        (
            "\n".join(own_block_hashes),
            "\n".join(neighbor_block_hashes),
            "\n".join(header_facts),
            extractor_version,
        )
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def _is_anchor(digest: str, params: ChunkerParams) -> bool:
    return int(digest[:16], 16) % params.anchor_modulus == 0


def _owner_runs(sections: tuple[Section, ...]) -> list[tuple[Section, int, int]]:
    runs: list[tuple[Section, int, int]] = []
    for section in sections:
        prefix = f"{section.path}."
        children = sorted(
            (other.block_start, other.block_end)
            for other in sections
            if other.path.startswith(prefix)
            and "." not in other.path.removeprefix(prefix)
        )
        cursor = section.block_start
        for child_start, child_end in children:
            if child_start > cursor:
                runs.append((section, cursor, child_start - 1))
            cursor = max(cursor, child_end + 1)
        if cursor <= section.block_end:
            runs.append((section, cursor, section.block_end))
    return sorted(runs, key=lambda run: run[1])


def _pack_run(
    section: Section,
    blocks: tuple[Block, ...],
    markdown: str,
    params: ChunkerParams,
    first_ordinal: int,
) -> list[Chunk]:
    chunks: list[Chunk] = []
    run: list[Block] = []
    run_tokens = 0
    since_anchor = params.anchor_min_gap_tokens

    def flush() -> None:
        nonlocal run, run_tokens
        if run:
            chunks.append(
                Chunk(
                    ordinal=first_ordinal + len(chunks),
                    section_path=section.path,
                    block_start=run[0].ordinal,
                    block_end=run[-1].ordinal,
                    start=run[0].start,
                    end=run[-1].end,
                    content_hash=chunk_content_hash(tuple(b.block_hash for b in run)),
                    token_count=run_tokens,
                )
            )
        run, run_tokens = [], 0

    for block in blocks:
        tokens = count_tokens(markdown[block.start : block.end])
        anchored = (
            _is_anchor(block.block_hash, params)
            and since_anchor >= params.anchor_min_gap_tokens
        )
        if anchored:
            if any(item.kind is not BlockKind.HEADING for item in run):
                flush()  # never strand a heading away from its own text
            since_anchor = 0
        elif run and run_tokens + tokens > params.token_budget:
            flush()
        run.append(block)
        run_tokens += tokens
        since_anchor += tokens
        if run_tokens > params.token_budget:
            flush()
    flush()
    return chunks


def _emit(
    tokens: list[Token],
    index: int,
    markdown: str,
    lines: list[int],
    ordinal: int,
) -> tuple[int, Block | None]:
    token = tokens[index]
    kind: BlockKind | None = None
    consumed = 1
    level: int | None = None
    title: str | None = None
    if token.type in _LISTS:
        return 1, None
    if token.type == "list_item_open":
        kind = BlockKind.LIST_ITEM
        consumed = _close(tokens, index, "list_item_close") - index + 1
    elif token.type in _ATOMIC:
        kind = BlockKind.TABLE if token.type == "table_open" else BlockKind.QUOTE
        consumed = _close(tokens, index, _ATOMIC[token.type]) - index + 1
    elif token.type == "heading_open":
        kind, consumed = BlockKind.HEADING, 3
        level = int(token.tag.removeprefix("h"))
        title = _heading_text(tokens[index + 1])
    elif token.type == "paragraph_open":
        kind, consumed = BlockKind.PARAGRAPH, 3
    elif token.type in {"fence", "code_block"}:
        kind = BlockKind.CODE
    if kind is None or token.map is None:
        return consumed, None
    start = lines[token.map[0]]
    raw = markdown[start : lines[token.map[1]]].rstrip("\r\n")
    return consumed, Block(
        ordinal=ordinal,
        kind=kind,
        start=start,
        end=start + len(raw),
        block_hash=block_hash(raw),
        heading_level=level,
        heading_title=title,
    )


def _close(tokens: list[Token], index: int, close_type: str) -> int:
    level = tokens[index].level
    for probe in range(index + 1, len(tokens)):
        if tokens[probe].type == close_type and tokens[probe].level == level:
            return probe
    msg = f"unbalanced Markdown container at token {index}"
    raise ValueError(msg)


def _heading_text(token: Token) -> str:
    if token.children is None:
        return token.content.strip()
    pieces = [
        " " if child.type in {"softbreak", "hardbreak"} else child.content
        for child in token.children
        if child.type in {"text", "code_inline", "image", "softbreak", "hardbreak"}
    ]
    return " ".join("".join(pieces).split())
