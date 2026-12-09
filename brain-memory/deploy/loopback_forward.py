"""Expose one upstream TCP service on this network namespace's loopback.

The engine accepts local models only on a loopback origin. In compose, the API
and worker share this container's network namespace, so the host's Ollama
appears to them as 127.0.0.1:11434 without opening any extra port.
"""

import asyncio
import os

LISTEN = ("127.0.0.1", 11434)


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def _serve(
    client_r: asyncio.StreamReader, client_w: asyncio.StreamWriter
) -> None:
    host, _, port = os.environ.get(
        "MODEL_UPSTREAM", "host.docker.internal:11434"
    ).rpartition(":")
    try:
        up_r, up_w = await asyncio.open_connection(host, int(port))
    except OSError:
        client_w.close()
        return
    await asyncio.gather(_pipe(client_r, up_w), _pipe(up_r, client_w))


async def main() -> None:
    server = await asyncio.start_server(_serve, *LISTEN)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
