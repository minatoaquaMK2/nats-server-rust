#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Same R3 regression with >16 MiB of encoded log payload and a multi-frame snapshot."""
import asyncio
from verify_compaction import exercise_cluster
from verify_log_limit import cli, run


async def beyond_16mib(lab):
    await exercise_cluster(lab, last=56, hole=42, large=True)


if __name__ == "__main__":
    options = cli(traceable=True).parse_args()
    asyncio.run(run(options.server, options.out, beyond_16mib, trace=options.trace))
