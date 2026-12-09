"""Resumable file client for the authorized content API, without shell capture."""

from __future__ import annotations

import argparse
import base64
import hashlib
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse
from uuid import uuid4

import httpx
from pydantic import ValidationError

from brain_memory.domain.activity import ObjectRef
from brain_memory.domain.content import (
    CHUNK_BYTES,
    AssetInput,
    AssetStatus,
    ChunkInput,
    MediaType,
    digest,
)
from brain_memory.domain.models import MemoryModel
from brain_memory.interfaces.cli import private_file


class UploadReceipt(MemoryModel):
    """Durable request identity; no API credential is written into this file."""

    identifier: str
    manifest: AssetInput
    endpoint: str


def file_hash(path: Path) -> str:
    """Hash incrementally without loading the full document into RAM."""
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(CHUNK_BYTES), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def upload(
    client: httpx.Client,
    endpoint: str,
    path: Path,
    receipt_path: Path,
    media_type: MediaType,
    objects: tuple[ObjectRef, ...],
) -> AssetStatus:
    """Resume the same original after restart; changed files require a new receipt."""
    checksum = file_hash(path)
    if receipt_path.exists():
        receipt = UploadReceipt.model_validate_json(receipt_path.read_bytes())
        if (
            receipt.endpoint != endpoint
            or receipt.manifest.sha256 != checksum
            or receipt.manifest.size != path.stat().st_size
        ):
            raise ValueError("receipt does not match this endpoint and file")
    else:
        receipt = UploadReceipt(
            identifier=uuid4().hex,
            endpoint=endpoint,
            manifest=AssetInput(
                media_type=media_type,
                size=path.stat().st_size,
                sha256=checksum,
                objects=objects,
                captured_at=datetime.now(UTC),
            ),
        )
        private_file(receipt_path, receipt.model_dump_json())
    url = endpoint + "/assets/" + receipt.identifier
    response = client.put(url, json=receipt.manifest.model_dump(mode="json"))
    response.raise_for_status()
    status = AssetStatus.model_validate(response.json())
    received = set(status.received)
    with path.open("rb") as stream:
        for index in range(receipt.manifest.chunk_count):
            data = stream.read(CHUNK_BYTES)
            if index not in received:
                chunk = ChunkInput(
                    data_base64=base64.b64encode(data).decode(), sha256=digest(data)
                )
                response = client.put(url + f"/chunks/{index}", json=chunk.model_dump())
                response.raise_for_status()
    response = client.post(url + "/finalize", timeout=120)
    response.raise_for_status()
    result = AssetStatus.model_validate(response.json())
    if result.state != "ready" or result.manifest != receipt.manifest:
        raise ValueError("server did not confirm the original")
    return result


def download(
    client: httpx.Client, endpoint: str, identifier: str, output: Path
) -> None:
    """Recover and verify original bytes into a new file, never overwrite a file."""
    response = client.get(endpoint + "/assets/" + identifier)
    response.raise_for_status()
    status = AssetStatus.model_validate(response.json())
    if status.state != "ready":
        raise ValueError("original is incomplete")
    checksum = hashlib.sha256()
    with output.open("xb") as stream:
        output.chmod(0o600)
        for index in range(status.manifest.chunk_count):
            response = client.get(endpoint + f"/assets/{identifier}/chunks/{index}")
            response.raise_for_status()
            data = ChunkInput.model_validate(response.json()).decode()
            checksum.update(data)
            stream.write(data)
        if checksum.hexdigest() != status.manifest.sha256:
            raise ValueError("download integrity failed; output is incomplete")


def main() -> None:
    """Run a bounded local/HTTPS client using a private key file."""
    parser = argparse.ArgumentParser(description="Brain Memory original content")
    parser.add_argument("command", choices=("upload", "download"))
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--key-file", type=Path, required=True)
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--identifier")
    parser.add_argument("--media-type", default="text/plain")
    parser.add_argument("--object-kind", default="document")
    parser.add_argument("--object-id", default="approved-document")
    args = parser.parse_args()
    url = urlparse(args.endpoint)
    if (
        (
            url.scheme != "https"
            and not (
                url.scheme == "http"
                and url.hostname in {"localhost", "127.0.0.1", "::1"}
            )
        )
        or url.username
        or url.password
        or url.query
        or url.fragment
    ):
        parser.error("endpoint requires HTTPS or loopback without credentials/query")
    try:
        token = args.key_file.read_text().strip()
        with httpx.Client(
            headers={"Authorization": "Bearer " + token},
            timeout=30,
            follow_redirects=False,
            trust_env=False,
        ) as client:
            endpoint = args.endpoint.rstrip("/")
            if args.command == "upload":
                if args.receipt is None:
                    raise ValueError("receipt required")
                result = upload(
                    client,
                    endpoint,
                    args.file,
                    args.receipt,
                    args.media_type,
                    (ObjectRef(kind=args.object_kind, identifier=args.object_id),),
                )
                print(result.model_dump_json())
            else:
                if args.identifier is None:
                    raise ValueError("identifier required")
                download(client, endpoint, args.identifier, args.file)
                print("Original bytes downloaded and verified.")
    except OSError, ValueError, ValidationError, httpx.HTTPError:
        parser.exit(
            1,
            "Content operation failed. Keep the upload receipt and retry. "
            "No original was marked complete by this client.\n",
        )


if __name__ == "__main__":
    main()
