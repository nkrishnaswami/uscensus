import asyncio

import pytest
import sqlalchemy
from httpx_caching._models import Headers, Response

from uscensus.util.datastores.sqlalchemy import (
    AsyncSqlAlchemyDataStore,
    SyncSqlAlchemyDataStore,
)


@pytest.mark.asyncio
async def test_AsyncSqlAlchemyCache():
    cache = await AsyncSqlAlchemyDataStore.create(
        'sqlite+aiosqlite://', table_name='test',
    )
    assert cache.table.name == 'test'

    async with cache.aengine.connect() as conn:
        row = (await conn.execute(sqlalchemy.text('SELECT COUNT(*) FROM test'))).fetchone()
        assert row[0] == 0

        assert (await cache.aget('empty')) == (None, None)

        await cache.aset('empty', Response(200, Headers(), False), {}, b'')
        resp, vary = await cache.aget('empty')
        assert vary == {}
        assert resp.extensions == {}
        assert resp.headers == Headers()
        assert resp.status_code == 200

        row = (await conn.execute(sqlalchemy.text('SELECT COUNT(*) FROM test'))).fetchone()
        assert row[0] == 1

        await cache.adelete('empty')
        assert await cache.aget('empty') == (None, None)

        row = (await conn.execute(sqlalchemy.text('SELECT COUNT(*) FROM test'))).fetchone()
        assert row[0] == 0


@pytest.mark.asyncio
async def test_async_in_memory_cache_is_shared_by_concurrent_tasks():
    """An in-memory database exists per connection; concurrent tasks
    used to open new connections and find no table.
    """
    cache = AsyncSqlAlchemyDataStore('sqlite+aiosqlite://')

    async def roundtrip(i: int) -> int:
        await cache.aset(f'k{i}', Response(200, Headers(), False), {}, b'')
        response, _ = await cache.aget(f'k{i}')
        return response.status_code

    assert await asyncio.gather(*(roundtrip(i) for i in range(20))) \
        == [200] * 20
    async with cache.aengine.connect() as conn:
        count = await conn.scalar(sqlalchemy.text('SELECT COUNT(*) FROM urlcache'))
    assert count == 20


def test_async_in_memory_cache_across_event_loops():
    cache = AsyncSqlAlchemyDataStore('sqlite+aiosqlite://')
    asyncio.run(cache.aset('k', Response(200, Headers(), False), {}, b''))
    response, _ = asyncio.run(cache.aget('k'))
    assert response.status_code == 200


@pytest.mark.parametrize('connstr,expected', [
    ('sqlite://', True),
    ('sqlite+aiosqlite://', True),
    ('sqlite:///:memory:', True),
    ('sqlite+aiosqlite:///cache.db', False),
    ('postgresql+asyncpg://localhost/census', False),
])
def test_in_memory(connstr, expected):
    from uscensus.util.datastores.sqlalchemy import _in_memory
    assert _in_memory(connstr) is expected


def test_SqlAlchemyCache_sync():
    cache = SyncSqlAlchemyDataStore(
        'sqlite://', table_name='test',
    )
    assert cache.table.name == 'test'

    with cache.engine.connect() as conn:
        row = conn.execute(sqlalchemy.text(
            'SELECT COUNT(*) FROM test')).fetchone()
        assert row[0] == 0

        assert cache.get('empty') == (None, None)

        cache.set('empty', Response(200, Headers(), False), {}, b'')
        resp, vary = cache.get('empty')
        assert vary == {}
        assert resp.extensions == {}
        assert resp.headers == Headers()
        assert resp.status_code == 200

        row = conn.execute(sqlalchemy.text(
            'SELECT COUNT(*) FROM test')).fetchone()
        assert row[0] == 1

        cache.delete('empty')
        assert cache.get('empty') == (None, None)

        row = conn.execute(sqlalchemy.text(
            'SELECT COUNT(*) FROM test')).fetchone()
        assert row[0] == 0
