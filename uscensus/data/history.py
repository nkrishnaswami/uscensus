"""Following a table's variables across vintages.

Variable IDs are not stable from one vintage to the next.  The Census
Bureau renumbers a table's variables when it adds or removes lines, and
the old IDs are then reused for other lines: in the ACS data profile
DP02, `DP02_0067E` was the percent with a bachelor's degree or higher
through 2018 and is the number of high school graduates from 2019, and
136 of its variables changed numbers between 2017 and 2019.  Querying
the same ID in every vintage can therefore return different data
without any error.

`variable_history` follows each variable of a table by its label
instead, from one vintage's group document to the next (about 400 KB
for a data profile, much less for a detailed table), in these steps:

 1. `'same'`: the identical label.
 2. `'normalized'`: the same label after folding case, spacing,
    hyphens between words, apostrophes and trailing colons (the 2020 releases added colons to
    labels such as `'Estimate!!Total:'`) and replacing years.
 3. `'ancestors'`: the same last label element, with the ancestors of
    one a subset of the other's (e.g. a heading inserted above it, as
    `'Population 25 years and over'` was in DP02 in 2017).
 4. `'fuzzy'`: the most similar label (`difflib`), if both it and its
    last element are similar enough (`DEFAULT_CUTOFF`), and only between
    estimates that agree on whether they are a percent.  A suggestion to
    check, not a certainty.

The first step that finds a single variable decides; one that finds
several leaves the variable `'ambiguous'`, with the candidates.  The
match of a later vintage is as weak as the weakest step on the way to
it.  Estimates (`E`) and percents (`PE`) are matched separately; a
variable's margin of error has the same ID with `M` for `E` (`PM` for
`PE`).

`variable_renames` turns a history into each vintage's IDs mapped to the
base vintage's, margins of error included, to query each vintage and
give the results the same column names.
"""
import asyncio
import difflib
import itertools
import logging
import re
from collections.abc import Iterable, Sequence

import httpx
import pandas as pd

from uscensus.data.model import Variable
from uscensus.data.wrappers import _parse_variables
from uscensus.util.errors import CensusHTTPError
from uscensus.util.webcache import afetch, fetch

_logger = logging.getLogger(__name__)

API_URL = 'https://api.census.gov/data'

# The steps of a match, from the strongest to the weakest.
MATCHES = ('same', 'normalized', 'ancestors', 'fuzzy')

# The least `difflib` similarity of two normalized labels for a fuzzy
# match.  Lower, and different lines of a table (e.g. two age ranges)
# start to match each other.
DEFAULT_CUTOFF = 0.9

# The kinds of variable matched: estimates and percents (data profiles
# and comparison profiles).  Margins of error and annotations follow
# their estimate's ID.
_KIND = re.compile(r'(PE|E)$')

# The first label element that names the kind of variable rather than
# what it counts (`'Estimate!!Total'`).
_KIND_WORDS = {'estimate', 'percent', 'percent estimate', 'margin of error',
               'percent margin of error'}

# The margin of error that goes with each kind of variable.
_MOE = {'E': 'M', 'PE': 'PM'}

# A leading 'percent' in a percent variable's label element, which says
# nothing more ('Percent high school graduate or higher').
_PERCENT = re.compile(r'^percent (?=.)')

_YEAR = re.compile(r'\b(?:19|20)\d\d\b')
# Spacing, and hyphens between words ('foreign-born', 'foreign born').
_SPACE = re.compile(r'(?<=[^\W\d])-(?=[^\W\d])|\s+')


# ---------------------------------------------------------------------------
# Labels
# ---------------------------------------------------------------------------

def _normalize(element: str) -> str:
    element = element.replace('\u2019', "'").casefold()
    element = _YEAR.sub('####', _SPACE.sub(' ', element))
    return element.strip(' :,')


def _moe(variable: str) -> str:
    """The ID of an estimate's or percent's margin of error."""
    return _KIND.sub(lambda m: _MOE[m[1]], variable)


class _Line:
    """One estimate or percent variable of a table."""

    def __init__(self, variable: str, label: str) -> None:
        self.variable = variable
        self.label = label
        self.kind = 'PE' if variable.endswith('PE') else 'E'
        path = [_normalize(e) for e in label.split('!!')]
        if len(path) > 1 and path[0] in _KIND_WORDS:
            path = path[1:]
        if self.kind == 'PE':
            path = [_PERCENT.sub('', e) for e in path]
        self.path = tuple(path)
        self.leaf = self.path[-1]
        self.ancestors = frozenset(self.path[:-1])
        self.text = ' / '.join(self.path)
        # Whether an estimate is a percent (as some were in older data
        # profiles): fuzzy matches must agree.
        self.percent = self.kind == 'E' and 'percent' in self.text


def _lines(variables: dict[str, Variable], group: str) -> dict[str, _Line]:
    prefix = f'{group}_'
    return {name: _Line(name, v.label) for name, v in variables.items()
            if name.startswith(prefix) and _KIND.search(name)}


# ---------------------------------------------------------------------------
# Matching one vintage to the next
# ---------------------------------------------------------------------------

class _Match:
    """Where one variable went in the next vintage."""

    def __init__(self, variable: str | None, step: str | None,
                 candidates: tuple[str, ...] = ()) -> None:
        self.variable = variable
        self.step = step
        self.candidates = candidates


def _ancestry(a: _Line, b: _Line) -> bool:
    return (a.leaf == b.leaf
            and (a.ancestors <= b.ancestors or b.ancestors <= a.ancestors))


def _similar(a: str, b: str, cutoff: float) -> bool:
    matcher = difflib.SequenceMatcher(None, a, b)
    return (matcher.real_quick_ratio() >= cutoff
            and matcher.quick_ratio() >= cutoff and matcher.ratio() >= cutoff)


def _fuzzy(a: _Line, pool: list[_Line],
           cutoff: float) -> list[tuple[float, _Line]]:
    """The most similar labels, if similar enough (several if tied),
    with their similarity.
    """
    scored = []
    for b in pool:
        if b.percent != a.percent:
            continue
        # The last elements must be similar too: otherwise a long shared
        # heading makes 'Bachelor\'s degree' look like 'Bachelor\'s degree
        # or higher'.
        if _similar(a.text, b.text, cutoff) \
                and _similar(a.leaf, b.leaf, cutoff):
            scored.append((difflib.SequenceMatcher(None, a.text,
                                                   b.text).ratio(), b))
    best = max((ratio for ratio, _ in scored), default=None)
    return [(ratio, b) for ratio, b in scored if ratio == best]


def _match(source: dict[str, _Line], target: dict[str, _Line],
           cutoff: float) -> dict[str, _Match]:
    """Each source variable's match among the target's, step by step.

    A step considers only the target variables no earlier match took.
    Where several sources find the same target, the most similar wins
    and the others try again; equally similar ones are ambiguous.
    """
    def same(a: _Line, pool: list[_Line]) -> list[tuple[float, _Line]]:
        return [(1.0, b) for b in pool if b.label == a.label]

    def normalized(a: _Line, pool: list[_Line]
                   ) -> list[tuple[float, _Line]]:
        return [(1.0, b) for b in pool if b.path == a.path]

    def ancestors(a: _Line, pool: list[_Line]) -> list[tuple[float, _Line]]:
        return [(1.0, b) for b in pool if _ancestry(a, b)]

    def fuzzy(a: _Line, pool: list[_Line]) -> list[tuple[float, _Line]]:
        return _fuzzy(a, pool, cutoff)

    steps = {'same': same, 'normalized': normalized,
             'ancestors': ancestors, 'fuzzy': fuzzy}
    result: dict[str, _Match] = {}
    taken: set[str] = set()
    for step, find in steps.items():
        progress = True
        while progress:
            progress = False
            claims: dict[str, list[tuple[float, str]]] = {}
            for name, line in source.items():
                if name in result:
                    continue
                pool = [b for b in target.values()
                        if b.kind == line.kind and b.variable not in taken]
                candidates = find(line, pool)
                if len(candidates) > 1:
                    result[name] = _Match(None, 'ambiguous', tuple(
                        b.variable for _, b in candidates))
                elif candidates:
                    score, b = candidates[0]
                    claims.setdefault(b.variable, []).append((score, name))
            for variable, claimants in claims.items():
                best = max(score for score, _ in claimants)
                winners = [name for score, name in claimants
                           if score == best]
                if len(winners) == 1:
                    result[winners[0]] = _Match(variable, step)
                    taken.add(variable)
                    progress = True
                else:
                    for name in winners:
                        result[name] = _Match(None, 'ambiguous', (variable,))
    for name in source:
        result.setdefault(name, _Match(None, None))
    return result


# ---------------------------------------------------------------------------
# Chaining vintages
# ---------------------------------------------------------------------------

def _weaker(first: str, second: str) -> str:
    return max(first, second, key=MATCHES.index)


class _History:
    """A checked `variable_history` request, and the history from the
    group documents it downloads.
    """

    def __init__(self, dataset: str, group: str, vintages: Iterable[int],
                 base: int | None, variables: Sequence[str] | None,
                 cutoff: float) -> None:
        self.vintages = sorted({int(v) for v in vintages})
        if not self.vintages:
            raise ValueError('Give at least one vintage')
        self.base = self.vintages[-1] if base is None else int(base)
        if self.base not in self.vintages:
            raise ValueError(f'The base vintage {self.base} is not one of '
                             f'the vintages {self.vintages}')
        if not 0 < cutoff <= 1:
            raise ValueError(f'cutoff must be in (0, 1], not {cutoff}')
        self.dataset = dataset.strip('/')
        self.group = group
        self.variables = None if variables is None else list(variables)
        self.cutoff = cutoff

    def url(self, vintage: int) -> str:
        return f'{API_URL}/{vintage}/{self.dataset}/groups/{self.group}.json'

    def missing(self, vintage: int, error: CensusHTTPError) -> None:
        """Handle a failed download: a 404 means no such table that
        vintage.
        """
        if error.status_code != 404:
            raise error
        if vintage == self.base:
            raise ValueError(f'{self.dataset} has no group {self.group} in '
                             f'{vintage}, the base vintage') from error
        _logger.warning('%s has no group %s in %d; skipping it',
                        self.dataset, self.group, vintage)

    def history(self, documents: dict[int, dict[str, Variable] | None]
                ) -> pd.DataFrame:
        tables = {v: _lines(doc, self.group)
                  for v, doc in documents.items() if doc is not None}
        base = tables[self.base]
        names = list(base) if self.variables is None else self.variables
        unknown = [n for n in names if n not in base]
        if unknown:
            raise ValueError(
                f'Not estimate or percent variables of {self.group} in '
                f'{self.base}: {unknown}')
        found: dict[tuple[str, int],
                    tuple[str | None, str | None, tuple[str, ...]]] = {
            (n, self.base): (n, 'same', ()) for n in names}
        present = [v for v in self.vintages if v in tables]
        at = present.index(self.base)
        for chain in (present[at:], present[at::-1]):
            current = {n: (n, 'same') for n in names}
            for here, there in itertools.pairwise(chain):
                source = {current[n][0]: tables[here][current[n][0]]
                          for n in current}
                links = _match(source, tables[there], self.cutoff)
                following: dict[str, tuple[str, str]] = {}
                for n, (variable, step) in current.items():
                    link = links[variable]
                    if link.variable is not None and link.step is not None:
                        weakest = _weaker(step, link.step)
                        following[n] = (link.variable, weakest)
                        found[n, there] = (link.variable, weakest, ())
                    elif link.step == 'ambiguous':
                        found[n, there] = (None, 'ambiguous',
                                           link.candidates)
                current = following
        rows = []
        for n in names:
            for vintage in self.vintages:
                matched, how, candidates = found.get((n, vintage),
                                                     (None, None, ()))
                table = tables.get(vintage, {})
                rows.append({
                    'VARIABLE': n,
                    'LABEL': base[n].label,
                    'VINTAGE': vintage,
                    'MATCHED': matched,
                    'MATCHED_LABEL': (table[matched].label
                                      if matched is not None else None),
                    'MATCH': how,
                    'REUSED': n in table and n != matched,
                    'CANDIDATES': candidates,
                })
        return pd.DataFrame(rows, columns=[
            'VARIABLE', 'LABEL', 'VINTAGE', 'MATCHED', 'MATCHED_LABEL',
            'MATCH', 'REUSED', 'CANDIDATES'])


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def variable_history(
        client: httpx.Client,
        dataset: str,
        group: str,
        vintages: Iterable[int],
        *,
        base: int | None = None,
        variables: Sequence[str] | None = None,
        cutoff: float = DEFAULT_CUTOFF,
) -> pd.DataFrame:
    """Follow a table's variables across vintages by their labels.

    Args:
        client: The client to fetch the group documents with.
        dataset: The dataset's API path, e.g. `'acs/acs5'` or
            `'acs/acs5/profile'`.
        group: The table, e.g. `'B19001'` or `'DP02'`.
        vintages: The years to follow the variables through.  A year
            without the table (e.g. the ACS 1-year in 2020) is logged
            and skipped: its rows have no match, and later years are
            matched from the year before it.
        base: The year whose variable IDs to follow; by default the
            latest.
        variables: The base year's estimate (`E`) or percent (`PE`)
            variables to follow; by default all of the table's.
        cutoff: The least similarity of a fuzzy match.

    Returns:
        One row per variable and vintage: `VARIABLE` and `LABEL` (in the
        base vintage), `VINTAGE`, `MATCHED` (the variable's ID that
        vintage, or None), `MATCHED_LABEL`, `MATCH` (the weakest step on
        the way: `'same'`, `'normalized'`, `'ancestors'`, `'fuzzy'`,
        `'ambiguous'`, or None for no match), `REUSED` (whether the
        base ID exists that vintage but means something else, so
        querying it would return other data), and `CANDIDATES` (the
        variables an ambiguous match could be).  `pivot(index='VARIABLE',
        columns='VINTAGE', values='MATCHED')` gives a table of IDs, and
        `variable_renames` each vintage's IDs mapped to the base's.

    Raises:
        ValueError: No vintages, a base vintage that is not one of them
            or has no such table, a cutoff outside (0, 1], or variables
            that are not the base table's estimates or percents.
        uscensus.util.CensusError: A download failed for another reason.

    Example:
        ```python
        history = variable_history(client, 'acs/acs5/profile', 'DP02',
                                   range(2015, 2024),
                                   variables=['DP02_0068E'])
        history[['VINTAGE', 'MATCHED', 'MATCH', 'REUSED']]
        ```
    """
    request = _History(dataset, group, vintages, base, variables, cutoff)
    documents: dict[int, dict[str, Variable] | None] = {}
    for vintage in request.vintages:
        try:
            documents[vintage] = _parse_variables(
                fetch(client, request.url(vintage)).content)
        except CensusHTTPError as e:
            request.missing(vintage, e)
            documents[vintage] = None
    return request.history(documents)


async def avariable_history(
        client: httpx.AsyncClient,
        dataset: str,
        group: str,
        vintages: Iterable[int],
        *,
        base: int | None = None,
        variables: Sequence[str] | None = None,
        cutoff: float = DEFAULT_CUTOFF,
) -> pd.DataFrame:
    """See `variable_history`."""
    request = _History(dataset, group, vintages, base, variables, cutoff)

    async def document(vintage: int) -> dict[str, Variable] | None:
        try:
            response = await afetch(client, request.url(vintage))
        except CensusHTTPError as e:
            request.missing(vintage, e)
            return None
        return _parse_variables(response.content)

    found = await asyncio.gather(*map(document, request.vintages))
    return request.history(dict(zip(request.vintages, found, strict=True)))


def variable_renames(
        history: pd.DataFrame,
        *,
        matches: Sequence[str] = MATCHES,
        moes: bool = True,
) -> dict[int, dict[str, str]]:
    """Each vintage's variable IDs, mapped to the base vintage's, from a
    `variable_history` result.

    With them, a query of each vintage asks for the right variables and
    its columns take the base vintage's names, so that results of
    different vintages line up, for `uscensus.geo.harmonize` or
    comparisons.  Only variables matched by one of `matches` are
    included: ambiguous and unmatched ones never are.

    Args:
        history: From `variable_history`.
        matches: The steps to accept (see `MATCHES`): e.g.
            `('same', 'normalized')` to leave out the matches by
            ancestors and the fuzzy suggestions.
        moes: Whether to include each variable's margin of error (`M` for
            an estimate's `E`, `PM` for a percent's `PE`).

    Returns:
        A mapping from each vintage in `history` to a mapping from that
        vintage's IDs to the base vintage's (empty for a vintage with no
        accepted matches, such as one without the table).

    Raises:
        ValueError: `matches` names an unknown step.

    Example:
        ```python
        history = variable_history(client, 'acs/acs5/profile', 'DP02',
                                   [2017, 2023], variables=['DP02_0068E'])
        renames = variable_renames(history)
        earlier = (QueryBuilder(profile_2017)
                   .set_fields(*renames[2017])
                   .set_geo_for('county', '*')
                   .query()
                   .rename(columns=renames[2017]))
        ```
    """
    unknown = sorted(set(matches) - set(MATCHES))
    if unknown:
        raise ValueError(f'Unknown match steps {unknown}: expected some of '
                         f'{list(MATCHES)}')
    renames: dict[int, dict[str, str]] = {
        int(v): {} for v in history['VINTAGE'].unique()}
    accepted = history[history['MATCH'].isin(matches)]
    for variable, vintage, matched in zip(
            accepted['VARIABLE'], accepted['VINTAGE'], accepted['MATCHED'],
            strict=True):
        renames[int(vintage)][matched] = variable
        if moes:
            renames[int(vintage)][_moe(matched)] = _moe(variable)
    return renames
