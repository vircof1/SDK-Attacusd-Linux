"""Open an agent session and print a credential-free state snapshot."""

import asyncio
import os

from attacus_sdk import AgentClient, AgentOptions


async def main() -> None:
    """Read credentials from the environment and always close the client."""
    options = AgentOptions(
        os.environ["ATTACUS_URL"], os.environ["ATTACUS_GUID"], os.environ["ATTACUS_SECRET"]
    )
    client = AgentClient(options)
    try:
        await client.start()
        state = await client.get_state()
        print(f"Agent {state.context.agent.guid}: {state.life_state}")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
