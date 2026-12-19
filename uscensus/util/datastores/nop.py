
"""Datastores that don't cache anything."""
from httpx_caching._models import Response

from uscensus.util.datastores.datastore import AsyncDataStore, SyncDataStore


class AsyncNopDataStore(AsyncDataStore):
    """A datastore for async clients that caches nothing, so every
    request goes to the server.
    """

    async def aget(self, key: str) -> tuple[Response | None,
                                            dict | None]:
        return (None, None)

    async def adelete(self, key: str) -> None:
        pass

    async def aset(self,
                   key: str,
                   response: Response,
                   vary_header_dict: dict,
                   response_body: bytes) -> None:
        pass

    async def aclose(self):
        pass


class SyncNopDataStore(SyncDataStore):
    """A datastore for sync clients that caches nothing, so every
    request goes to the server.
    """

    def get(self, key: str) -> tuple[Response | None,
                                     dict | None]:
        return (None, None)

    def delete(self, key: str) -> None:
        pass

    def set(self,
            key: str,
            response: Response,
            vary_header_dict: dict,
            response_body: bytes) -> None:
        pass

    def close(self):
        pass
