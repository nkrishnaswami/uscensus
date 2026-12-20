"""Deprecated: renamed `uscensus.geo`.

`uscensus.tiger` and its modules still work, as aliases of `uscensus.geo`
and its modules (`uscensus.tiger.states` is now `uscensus.geo.boundaries`),
but importing them warns, and they'll be removed in a future release.
"""
import sys
import warnings

from uscensus.geo import *  # noqa: F403
from uscensus.geo import __all__ as __all__
from uscensus.geo import boundaries, codes, names, tigerweb

warnings.warn(
    'uscensus.tiger is deprecated; use uscensus.geo (and '
    'uscensus.geo.boundaries for uscensus.tiger.states)',
    DeprecationWarning, stacklevel=2)

# The old module names, so that `import uscensus.tiger.states` and
# `from uscensus.tiger.tigerweb import ...` find the new modules.
states = boundaries
for _name, _module in {'states': boundaries, 'tigerweb': tigerweb,
                       'codes': codes, 'names': names}.items():
    sys.modules[f'{__name__}.{_name}'] = _module
