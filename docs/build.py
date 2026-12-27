"""Build the API documentation with pdoc, into docs/_build or the
directory given.

    uv run docs/build.py [OUTPUT_DIR]
"""
import re
import sys
from pathlib import Path

import pdoc
import pdoc.docstrings
import pdoc.render

# The modules to document.  pdoc follows `__all__`, which in the
# packages lists their public names but not their submodules, so the
# submodules with their own public API are listed here too.
MODULES = [
    'uscensus',
    'uscensus.data',
    'uscensus.data.history',
    'uscensus.data.inflation',
    'uscensus.data.moe',
    'uscensus.data.query',
    'uscensus.data.replicates',
    'uscensus.data.search',
    'uscensus.data.specialvalues',
    'uscensus.geo',
    'uscensus.geo.tigerweb',
    'uscensus.geo.assignments',
    'uscensus.geo.boundaries',
    'uscensus.geo.codes',
    'uscensus.geo.containment',
    'uscensus.geo.counties',
    'uscensus.geo.crosswalk',
    'uscensus.geo.gazetteer',
    'uscensus.geo.harmonization',
    'uscensus.geo.interpolation',
    'uscensus.geo.maps',
    'uscensus.geo.metro',
    'uscensus.geo.names',
    'uscensus.geo.zcta',
    'uscensus.lodes',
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


# An argument list entry for `*args` or `**kwargs`, e.g. "    *geoids: ...".
STAR_ARGUMENT = re.compile(r'^(\s+)(\*{1,2})(?=\w+:)', re.MULTILINE)

_google = pdoc.docstrings.google


def google(docstring: str) -> str:
    """Convert a Google-style docstring as pdoc does, escaping the stars of
    `*args` and `**kwargs` entries, which pdoc puts in bold (`**name:**`) as
    they are, so Markdown reads `***geoids:**` as a star and bold text.
    """
    return _google(STAR_ARGUMENT.sub(
        lambda match: match[1] + match[2].replace('*', '\\*'), docstring))


pdoc.docstrings.google = google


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
