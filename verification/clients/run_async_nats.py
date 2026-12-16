"""Start the selected server on loopback and run the compiled official Rust client probe."""
import argparse
import asyncio
from pathlib import Path

from official_client import server

async def run(binary, client):
    async with server(str(Path(binary).resolve())) as address:
        p = await asyncio.create_subprocess_exec(str(Path(client).resolve()), address)
        try:
            return await asyncio.wait_for(p.wait(), 15)
        except TimeoutError:
            p.kill()
            await p.wait()
            raise

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("server")
    p.add_argument("--client", default=str(Path(__file__).parent / "rust-client/target/debug/nats-compat-official-client"))
    a = p.parse_args()
    raise SystemExit(asyncio.run(run(a.server, a.client)))
