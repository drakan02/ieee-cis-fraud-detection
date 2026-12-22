"""Forward local development ports to services on the Compose network."""

import asyncio
from functools import partial


async def copy_stream(reader, writer):
    while chunk := await reader.read(64 * 1024):
        writer.write(chunk)
        await writer.drain()
    if writer.can_write_eof():
        writer.write_eof()


async def proxy(client_in, client_out, host, port):
    remote_out = None
    try:
        remote_in, remote_out = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=5)
        await asyncio.gather(copy_stream(client_in, remote_out), copy_stream(remote_in, client_out))
    except (OSError, TimeoutError):
        pass
    finally:
        client_out.close()
        if remote_out is not None:
            remote_out.close()


async def main():
    targets = {8081: "jobmanager", 8088: "scorer", 19092: "kafka"}
    targets[9042] = "cassandra"
    servers = [await asyncio.start_server(partial(proxy, host=host, port=port), "0.0.0.0", port)
               for port, host in targets.items()]
    await asyncio.gather(*(server.serve_forever() for server in servers))


if __name__ == "__main__":
    asyncio.run(main())
