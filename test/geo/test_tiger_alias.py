import importlib
import sys

import pytest

from uscensus import geo
from uscensus.geo import boundaries, names, tigerweb


def test_tiger_is_a_deprecated_alias_of_geo():
    for module in [m for m in sys.modules
                   if m == 'uscensus.tiger' or m.startswith('uscensus.tiger.')]:
        del sys.modules[module]
    with pytest.warns(DeprecationWarning, match='use uscensus.geo'):
        tiger = importlib.import_module('uscensus.tiger')
    import uscensus.tiger.tigerweb as old_tigerweb
    from uscensus.tiger.states import get_county_codes

    assert old_tigerweb is tigerweb
    assert get_county_codes is boundaries.get_county_codes
    assert tiger.states is boundaries
    assert tiger.match_names is names.match_names
    assert tiger.__all__ == geo.__all__
