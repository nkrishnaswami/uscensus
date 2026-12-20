"""Datastores that cache responses in a database, with SQLAlchemy."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import zlib

import sqlalchemy
from httpx_caching._models import Response
from httpx_caching._serializer import Serializer as ResponseSerializer
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import StaticPool

from uscensus.util.datastores.datastore import AsyncDataStore, SyncDataStore

_logger = logging.getLogger(__name__)


def _in_memory(connstr: str) -> bool:
    """Whether `connstr` names an in-memory SQLite database, which
    exists only within one connection.
    """
    url = sqlalchemy.engine.make_url(connstr)
    return (url.get_backend_name() == 'sqlite'
            and url.database in (None, '', ':memory:'))


class AsyncSqlAlchemyDataStore(AsyncDataStore):
    """Caches responses for an async client in a database table.

    The table is created, if needed, on first use (or by `create`).

    Args:
        connstr: An async SQLAlchemy database URL, e.g.
            `'sqlite+aiosqlite:///census-cache.db'`, or
            `'sqlite+aiosqlite://'` for an in-memory cache.
        table_name: The table to keep responses in.

    An in-memory database exists only within one connection, so for one
    the datastore keeps a single connection and runs one operation at a
    time on it, letting concurrent requests share the cache.
    """

    connstr: str
    aengine: AsyncEngine
    md: sqlalchemy.MetaData
    table: sqlalchemy.Table
    _async_initialized: bool

    def __init__(self, connstr: str, table_name: str = 'urlcache') -> None:
        _logger.debug(f'create: Instantiating async connection to {connstr}')
        self.connstr = connstr
        self._in_memory = _in_memory(connstr)
        self._lock: asyncio.Lock | None = None
        self._lock_loop: asyncio.AbstractEventLoop | None = None
        if self._in_memory:
            self.aengine = create_async_engine(
                self.connstr, logging_name=__name__, poolclass=StaticPool)
        else:
            self.aengine = create_async_engine(self.connstr,
                                               logging_name=__name__)
        self.md = sqlalchemy.MetaData()
        self.table = sqlalchemy.Table(
            table_name,
            self.md,
            sqlalchemy.Column('key',
                              sqlalchemy.String,
                              primary_key=True),
            sqlalchemy.Column('data',
                              sqlalchemy.BLOB,
                              nullable=False),
        )
        self._async_initialized = False

    def _serialized(self) -> contextlib.AbstractAsyncContextManager:
        """A lock around each operation for an in-memory database's one
        connection (one per event loop, since a lock belongs to one), or
        nothing.
        """
        if not self._in_memory:
            return contextlib.nullcontext()
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock, self._lock_loop = asyncio.Lock(), loop
        return self._lock

    async def _finish_async_init(self):
        if not self._async_initialized:
            async with self.aengine.connect() as conn:
                await conn.run_sync(self.md.create_all)
                self._async_initialized = True

    @classmethod
    async def create(cls, connstr: str, table_name: str = 'urlcache') -> AsyncSqlAlchemyDataStore:
        """Create a datastore and its table now, rather than on first
        use.  The arguments are as for the constructor.
        """
        cache = cls(connstr, table_name)
        await cache._finish_async_init()
        return cache

    async def aget(self, key: str) -> tuple[Response | None,
                                            dict | None]:
        _logger.debug(f'aget: key={key}')
        async with self._serialized():
            return await self._aget(key)

    async def _aget(self, key: str) -> tuple[Response | None,
                                             dict | None]:
        await self._finish_async_init()
        async with self.aengine.connect() as conn:
            result = await conn.execute(
                sqlalchemy.select(self.table.c.data).where(
                    self.table.c.key == key))
            row = result.fetchone()
            if row:
                ret = ResponseSerializer().loads(
                    zlib.decompress(row.data))
                _logger.debug('Hit')
                result.close()
                return ret
            _logger.debug('Miss')
        return None, None

    async def adelete(self, key: str) -> None:
        _logger.debug(f'adelete: key={key}')
        async with self._serialized():
            await self._finish_async_init()
            async with self.aengine.connect() as conn:
                async with conn.begin():
                    await conn.execute(
                        sqlalchemy.delete(self.table).where(
                            self.table.c.key == key))

    async def aset(self, key: str, response: Response,
                   vary_header_data: dict,
                   response_body: bytes) -> None:
        _logger.debug(f'aset: key={key}')
        async with self._serialized():
            await self._finish_async_init()
            async with self.aengine.connect() as conn:
                async with conn.begin():
                    await conn.execute(
                        sqlalchemy.delete(self.table).where(
                            self.table.c.key == key))
                    await conn.execute(
                        sqlalchemy.insert(self.table).values({
                            self.table.c.key: key,
                            self.table.c.data: zlib.compress(
                                ResponseSerializer().dumps(
                                    response,
                                    vary_header_data,
                                    response_body)),
                        }))

    async def aclose(self):
        """Do nothing: connections are opened and closed per request."""


class SyncSqlAlchemyDataStore(SyncDataStore):
    """Caches responses for a sync client in a database table, created
    if needed.

    Args:
        connstr: A SQLAlchemy database URL, e.g.
            `'sqlite:///census-cache.db'`, or `'sqlite://'` for an
            in-memory cache.
        table_name: The table to keep responses in.
    """

    connstr: str
    engine: sqlalchemy.engine.Engine
    md: sqlalchemy.MetaData
    table: sqlalchemy.Table

    def __init__(self, connstr: str, table_name: str = 'urlcache') -> None:
        _logger.debug(f'create: Instantiating async connection to {connstr}')
        self.connstr = connstr
        self.engine = sqlalchemy.create_engine(
            self.connstr, logging_name=__name__)
        self.md = sqlalchemy.MetaData()
        self.table = sqlalchemy.Table(
            table_name,
            self.md,
            sqlalchemy.Column('key',
                              sqlalchemy.String,
                              primary_key=True),
            sqlalchemy.Column('data',
                              sqlalchemy.BLOB,
                              nullable=False),
        )
        self.md.create_all(self.engine)

    def get(self, key: str) -> tuple[Response | None,
                                     dict | None]:
        _logger.debug(f'aget: key={key}')
        with self.engine.connect() as conn:
            result = conn.execute(
                sqlalchemy.select(self.table.c.data).where(
                    self.table.c.key == key))
            row = result.fetchone()
            if row:
                ret = ResponseSerializer().loads(
                    zlib.decompress(row.data))
                _logger.debug('Hit')
                result.close()
                return ret
            _logger.debug('Miss')
        return None, None

    def delete(self, key: str) -> None:
        _logger.debug(f'adelete: key={key}')
        with self.engine.connect() as conn:
            with conn.begin():
                conn.execute(
                    sqlalchemy.delete(self.table).where(
                        self.table.c.key == key))

    def set(self, key: str, response: Response,
            vary_header_data: dict,
            response_body: bytes) -> None:
        _logger.debug(f'aset: key={key}')
        with self.engine.connect() as conn:
            with conn.begin():
                conn.execute(
                    sqlalchemy.delete(self.table).where(
                        self.table.c.key == key))
                conn.execute(
                    sqlalchemy.insert(self.table).values(
                        {
                            self.table.c.key: key,
                            self.table.c.data: zlib.compress(
                                ResponseSerializer().dumps(
                                    response,
                                    vary_header_data,
                                    response_body)),
                        }))

    def close(self):
        """Do nothing: connections are opened and closed per request."""
