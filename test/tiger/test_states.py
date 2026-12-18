import pytest

from uscensus.tiger.states import (
    get_county_boundaries,
    get_county_codes,
    get_state_boundaries,
    get_state_codes,
)
from uscensus.util.datastores import SyncSqlAlchemyDataStore
from uscensus.util.webcache import make_client


@pytest.fixture
def client():
    return make_client(cache=SyncSqlAlchemyDataStore(
        'sqlite:///testing.db'), sync=True)


def test_get_county_boundaries_no_state_bad_res(client):
    with pytest.raises(ValueError):
        get_county_boundaries(client, resolution='20k')


@pytest.mark.network
def test_get_county_boundaries_no_state(client):
    df = get_county_boundaries(client)
    df = df.set_index('GEOID').sort_index()
    assert(len(df)) > 3000
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


@pytest.mark.network
def test_get_county_boundaries_usps_state(client):
    df = get_county_boundaries(client, state='AL')
    df = df.set_index('GEOID').sort_index()
    assert(len(df)) < 100
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


@pytest.mark.network
def test_get_county_boundaries_fips_state(client):
    df = get_county_boundaries(client, state='01')
    df = df.set_index('GEOID').sort_index()
    assert(len(df)) < 100
    assert '01001' in df.index
    autauga = df.loc['01001']
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STATEFP == '01'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'
    assert autauga.COUNTYFP == '001'


@pytest.mark.network
def test_get_county_boundaries_bad_fips_state(client):
    df = get_county_boundaries(client, state='99')
    assert len(df.index) == 0


@pytest.mark.network
def test_get_county_boundaries_bad_usps_state(client):
    df = get_county_boundaries(client, state='ZZ')
    assert len(df.index) == 0


def test_get_state_boundaries_no_state_bad_res(client):
    with pytest.raises(ValueError):
        get_state_boundaries(client, resolution='20k')


@pytest.mark.network
def test_get_state_boundaries_no_state(client):
    df = get_state_boundaries(client)
    df = df.set_index('GEOID').sort_index()
    assert '01' in df.index
    alabama = df.loc['01']
    assert alabama.NAME == 'Alabama'
    assert alabama.STATEFP == '01'
    assert alabama.STUSPS == 'AL'


@pytest.mark.network
def test_get_state_boundaries_bad_fips_state(client):
    df = get_state_boundaries(client, state='99')
    assert len(df.index) == 0


@pytest.mark.network
def test_get_state_boundaries_bad_usps_state(client):
    df = get_state_boundaries(client, state='ZZ')
    assert len(df.index) == 0


@pytest.mark.network
def test_get_county_codes_no_state(client):
    df = get_county_codes(client)
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert(len(df)) > 3000
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'


@pytest.mark.network
def test_get_county_codes_usps_state(client):
    df = get_county_codes(client, state='AL')
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert(len(df)) < 100
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'


@pytest.mark.network
def test_get_county_codes_fips_state(client):
    df = get_county_codes(client, state='01')
    df = df.set_index(['STATEFP', 'COUNTYFP']).sort_index()
    assert(len(df)) < 100
    assert ('01', '001') in df.index
    autauga = df.loc[('01', '001')]
    assert autauga.STATE_NAME == 'Alabama'
    assert autauga.STUSPS == 'AL'
    assert autauga.NAME == 'Autauga'


@pytest.mark.network
def test_get_county_codes_bad_fips_state(client):
    df = get_county_codes(client, state='99')
    assert len(df.index) == 0


@pytest.mark.network
def test_get_county_codes_bad_usps_state(client):
    df = get_county_codes(client, state='ZZ')
    assert len(df.index) == 0


@pytest.mark.network
def test_get_state_codes(client):
    df = get_state_codes(client)
    df = df.set_index('STATEFP').sort_index()
    assert '01' in df.index
    alabama = df.loc['01']
    assert alabama.NAME == 'Alabama'
    assert alabama.STUSPS == 'AL'


@pytest.mark.network
def test_get_state_boundaries_other_vintage(client):
    # The download URL follows the vintage (it was fixed at 2021).
    df = get_state_boundaries(client, state='RI', vintage=2023)
    assert df.NAME.tolist() == ['Rhode Island']


@pytest.mark.network
def test_get_county_boundaries_state_name(client):
    # This filtered on a nonexistent STATENAME column, raising KeyError.
    df = get_county_boundaries(client, state='Alabama')
    assert set(df.STUSPS) == {'AL'}
    assert len(df) == 67


@pytest.mark.network
def test_get_state_boundaries_by_name_and_gnis(client):
    assert get_state_boundaries(client, state='Rhode Island').STUSPS.tolist() == ['RI']
    gnis = get_state_boundaries(client, state='RI').STATENS.iloc[0]
    assert get_state_boundaries(client, state=gnis).NAME.tolist() == ['Rhode Island']


def test_boundary_url_and_layer():
    from uscensus.tiger import states
    assert states._boundaries_url('5m', 2023) == (
        'https://www2.census.gov/geo/tiger/GENZ2023/gdb/cb_2023_us_all_5m.zip')
    assert states._layer_name('county', '5m', 2023) == 'cb_2023_us_county_5m'
    with pytest.raises(ValueError, match='Invalid resolution'):
        states._boundaries_url('1m', 2023)


@pytest.fixture
def aclient():
    from uscensus.util.datastores import AsyncSqlAlchemyDataStore
    return make_client(cache=AsyncSqlAlchemyDataStore(
        'sqlite+aiosqlite:///testing.db'), sync=False)


@pytest.mark.network
@pytest.mark.asyncio
async def test_async_twins_match_sync(client, aclient):
    from uscensus.tiger.states import (
        aget_county_boundaries,
        aget_county_codes,
        aget_state_boundaries,
        aget_state_codes,
    )
    pairs = [
        (get_county_boundaries(client, state='Alabama'),
         await aget_county_boundaries(aclient, state='Alabama')),
        (get_state_boundaries(client, state='01'),
         await aget_state_boundaries(aclient, state='01')),
        (get_state_codes(client), await aget_state_codes(aclient)),
        (get_county_codes(client, state='AL'),
         await aget_county_codes(aclient, state='AL')),
    ]
    for sync_df, async_df in pairs:
        assert sync_df.drop(columns='geometry', errors='ignore').equals(
            async_df.drop(columns='geometry', errors='ignore'))
    await aclient.aclose()
