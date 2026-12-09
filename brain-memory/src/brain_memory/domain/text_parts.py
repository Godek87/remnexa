"""Bounded, deterministic text windows retaining exact original offsets."""

from __future__ import annotations

from brain_memory.domain.content import PART_BYTES, TextPart, digest


class TextPartitioner:
    """Incremental UTF-8 budget and sentence preference, never a tokenizer claim."""

    def __init__(self) -> None:
        """Hold only the current window; emitted parts are persisted by the caller."""
        self.buffer = ""
        self.start = 0
        self.index = 0
        self.emitted_end = 0

    def feed(self, text: str, *, final: bool = False) -> tuple[TextPart, ...]:
        """Accept at most one decoded upload chunk and return bounded windows."""
        self.buffer += text
        parts: list[TextPart] = []
        while len(self.buffer.encode()) > PART_BYTES:
            prefix = self.buffer.encode()[:PART_BYTES].decode("utf-8", errors="ignore")
            boundary = (
                max(
                    prefix.rfind(". "),
                    prefix.rfind("! "),
                    prefix.rfind("? "),
                    prefix.rfind("\n"),
                )
                + 1
            )
            end = boundary if boundary >= len(prefix) // 2 else len(prefix)
            parts.append(self._part(self.buffer[:end]))
            advance = max(1, end - 128)
            self.buffer = self.buffer[advance:]
            self.start += advance
        if final and self.start + len(self.buffer) > self.emitted_end:
            parts.append(self._part(self.buffer))
            self.buffer = ""
        return tuple(parts)

    def _part(self, text: str) -> TextPart:
        part = TextPart(
            index=self.index,
            start=self.start,
            end=self.start + len(text),
            text=text,
            sha256=digest(text.encode()),
        )
        self.emitted_end = part.end
        self.index += 1
        return part
