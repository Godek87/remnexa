"""Embeddings from the customer's loopback Ollama; text never leaves the host."""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from pydantic import BaseModel, ValidationError

from brain_memory.domain.work import WorkError
from brain_memory.infrastructure.local_model import require_loopback

if TYPE_CHECKING:
    from collections.abc import Sequence

    from brain_memory.infrastructure.local_model import LocalModelConfig

MAX_BATCH: Final = 64
MAX_CHARS: Final = 8000


class _Embeddings(BaseModel):
    embeddings: list[list[float]]


class OllamaEmbedder:
    """Batch ``/api/embed``; failures are content-free, retryable work errors."""

    def __init__(self, config: LocalModelConfig) -> None:
        """Require a configured embedding model on a loopback origin."""
        require_loopback(config.url)
        if config.embedding_model is None:
            raise ValueError("embedding model not configured")
        self.model_id = config.embedding_model
        self._url = config.url.rstrip("/") + "/api/embed"
        self._timeout = config.timeout_seconds

    def embed(self, texts: Sequence[str]) -> tuple[tuple[float, ...], ...]:
        """One vector per text, in order."""
        import httpx

        found: list[tuple[float, ...]] = []
        for start in range(0, len(texts), MAX_BATCH):
            batch = [text[:MAX_CHARS] for text in texts[start : start + MAX_BATCH]]
            try:
                with httpx.Client(timeout=self._timeout, trust_env=False) as client:
                    response = client.post(
                        self._url, json={"model": self.model_id, "input": batch}
                    )
                    response.raise_for_status()
                vectors = _Embeddings.model_validate_json(response.content).embeddings
            except (httpx.HTTPError, ValidationError) as error:
                raise WorkError("embedding_unavailable") from error
            if len(vectors) != len(batch) or not all(vectors):
                raise WorkError("embedding_unavailable")
            found.extend(tuple(vector) for vector in vectors)
        return tuple(found)
