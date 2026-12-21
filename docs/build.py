"""Build the API documentation with pdoc, into docs/_build or the
directory given.

    uv run docs/build.py [OUTPUT_DIR]
"""
import sys
from pathlib import Path

import pdoc
import pdoc.render

# The modules to document.  pdoc follows `__all__`, which in the
# packages lists their public names but not their submodules, so the
# submodules with their own public API are listed here too.
MODULES = [
    'uscensus',
    'uscensus.data',
    'uscensus.data.search',
    'uscensus.data.specialvalues',
    'uscensus.geo',
    'uscensus.geo.tigerweb',
    'uscensus.geo.boundaries',
    'uscensus.geo.codes',
    'uscensus.geo.containment',
    'uscensus.geo.counties',
    'uscensus.geo.crosswalk',
    'uscensus.geo.harmonization',
    'uscensus.geo.maps',
    'uscensus.geo.names',
    'uscensus.geo.zcta',
    'uscensus.geocode',
    'uscensus.geocode.bulk',
    'uscensus.geocode.single',
    'uscensus.util',
    'uscensus.util.errors',
    'uscensus.util.webcache',
    'uscensus.util.cache',
]

# "View source" links point at the code on GitHub's main branch.
SOURCE_URL = 'https://github.com/nkrishnaswami/uscensus/blob/main/uscensus/'


def main() -> None:
    output = Path(sys.argv[1] if len(sys.argv) > 1 else 'docs/_build')
    pdoc.render.configure(
        docformat='google',
        edit_url_map={'uscensus': SOURCE_URL},
        footer_text='uscensus',
    )
    pdoc.pdoc(*MODULES, output_directory=output)
    print(f'Wrote {output}/index.html')


if __name__ == '__main__':
    main()
