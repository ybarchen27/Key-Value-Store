from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger
import asyncio
import aiohttp


async def async_put(
    client: KVSClient,
    key: str,
    value: str,
    timeout: float | None = None,
) -> aiohttp.ClientResponse:
    async with aiohttp.ClientSession() as session:
        async with session.put(
            f"{client.base_url}/data/{key}",
            data=value,
            timeout=aiohttp.ClientTimeout(timeout),
        ) as response:
            return response


async def async_spam_multi_test(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        tasks = [
            async_put(client, f"test{i}", f"value{i}", timeout=5.0) for i in range(1000)
        ]

        await asyncio.gather(*tasks, return_exceptions=True)

        for i in range(1000):
            r = client.get(f"test{i}")
            assert r.status_code == 200, (
                f"expected get status code to be 200 for key test{i}, got {r.status_code}"
            )
            assert r.text == f"value{i}", (
                f"expected value to be value{i} for key test{i}, got {r.text}"
            )

        conductor.dump_all_container_logs(dir)
        return True, "ok"


def spam_multi(conductor: ClusterConductor, dir, log: Logger):
    # blocking call that waits for async function to complete
    return asyncio.run(async_spam_multi_test(conductor, dir, log))
