"""Datastores that cache responses in a database, with SQLAlchemy."""
from __future__ import annotations

import logging
import zlib

import sqlalchemy
from httpx_caching._models import Response
from httpx_caching._serializer import Serializer as ResponseSerializer
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from uscensus.util.datastores.datastore import AsyncDataStore, SyncDataStore

_logger = logging.getLogger(__name__)


class AsyncSqlAlchemyDataStore(AsyncDataStore):
    """Caches responses for an async client in a database table.

    The table is created, if needed, on first use (or by `create`).

    Args:
        connstr: An async SQLAlchemy database URL, e.g.
            `'sqlite+aiosqlite:///census-cache.db'`, or
            `'sqlite+aiosqlite://'` for an in-memory cache.
        table_name: The table to keep responses in.
    """

    connstr: str
    aengine: AsyncEngine
    md: sqlalchemy.MetaData
    table: sqlalchemy.Table
    _async_initialized: bool

    def __init__(self, connstr: str, table_name: str = 'urlcache') -> None:
        _logger.debug(f'create: Instantiating async connection to {connstr}')
        self.connstr = connstr
        self.aengine = create_async_engine(self.connstr, logging_name=__name__)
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
