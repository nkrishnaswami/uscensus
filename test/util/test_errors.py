import pickle

import httpx

from uscensus.util.errors import (
    CensusConnectionError,
    CensusError,
    CensusHTTPError,
    CensusKeyError,
    _connection_error,
)


def test_CensusError():
    e = CensusError('test')
    assert isinstance(e, Exception)


def test_hierarchy():
    for kind in (CensusConnectionError, CensusHTTPError, CensusKeyError):
        assert issubclass(kind, CensusError)
        # httpx stays an implementation detail.
        assert not issubclass(kind, httpx.HTTPError)


def test_http_error_attributes_and_pickling():
    response = httpx.Response(400, text='error: unknown variable')
    error = CensusHTTPError('400 Bad Request', url='https://u', response=response)
    assert (error.url, error.status_code, error.response) == (
        'https://u', 400, response)
    copy = pickle.loads(pickle.dumps(error))
    assert str(copy) == '400 Bad Request'
    assert (copy.url, copy.status_code) == ('https://u', 400)


def test_connection_error():
    error = _connection_error(httpx.ReadTimeout('timed out'), 'https://u', 3)
    assert type(error) is CensusConnectionError
    assert error.url == 'https://u'
    assert str(error) == 'ReadTimeout for url https://u after 3 attempts: timed out'
    assert str(pickle.loads(pickle.dumps(error))) == str(error)


def test_connection_error_without_message():
    error = _connection_error(httpx.ReadTimeout(''), 'https://u', 1)
    assert str(error) == 'ReadTimeout for url https://u: no details'
