from uscensus.util.errors import CensusError


def test_CensusError():
    e = CensusError('test')
    assert isinstance(e, Exception)
