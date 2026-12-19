"""Full-text search over the Census Data API's catalog and metadata.

Three levels, each a step towards a query:

 * `Catalog.search`: which dataset?  Ranks datasets by title,
   keywords (and API path, e.g. "acs/acs5") and description.
 * `Dataset.search_groups`: which table?  Ranks a dataset's groups by
   their description (concept), e.g. "Median Household Income in the
   Past 12 Months".
 * `Dataset.search_variables`: which variable?  Ranks a dataset's
   variables by concept and label, preferring a table's totals to its
   breakdowns and variables in the tables that match.  Margins of error
   and annotations, which repeat their estimate's label, are left out;
   request them with the estimates, e.g. with
   `QueryBuilder.set_fields(..., annotations=True)`.

Each builds its index the first time it is used, from metadata the
dataset loads anyway (one document each for the catalog, groups and
variables), and keeps it.  Searches are case insensitive, ignore
punctuation and match word stems ("rents" finds "rent").  By default
every word must match; when nothing does, results matching any word
are returned instead.  `search_variables_across` searches several
datasets' variables, fetching each one's variables (one request per
dataset), so it suits a short list.

The indexes use SQLite's FTS5 full-text search (in the standard
library's `sqlite3`).  With an async client, load each dataset's
metadata with `await dataset.aload()` before searching it.
"""
from __future__ import annotations

import re
import sqlite3
from typing import TYPE_CHECKING

import pandas as pd

from uscensus.data.query import _GEOGRAPHY_VARIABLES

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from uscensus.data.model import Variable
    from uscensus.data.wrappers import Dataset, Group

# The ways to combine a query's words: every word must match ('all'),
# any may ('any'), or every word, falling back to any when that
# matches nothing ('auto').
MATCH_MODES = ('all', 'any', 'auto')

# The names of the programs behind the API path codes, indexed with
# each dataset so that either finds it: titles say "ACS" in some
# vintages and "American Community Survey" in others.  Codes starting
# with a key in _PROGRAM_PREFIXES (e.g. "ecnbasic") take its name.
_PROGRAM_NAMES = {
    'acs': 'American Community Survey ACS',
    'asm': 'Annual Survey of Manufactures',
    'ase': 'Annual Survey of Entrepreneurs',
    'bds': 'Business Dynamics Statistics',
    'cbp': 'County Business Patterns',
    'cfspum': 'Commodity Flow Survey',
    'cps': 'Current Population Survey',
    'cre': 'Community Resilience Estimates',
    'dec': 'Decennial Census',
    'eits': 'Economic Indicators',
    'intltrade': 'International Trade',
    'nonemp': 'Nonemployer Statistics',
    'pdb': 'Planning Database',
    'pep': 'Population Estimates',
    'popproj': 'Population Projections',
    'pseo': 'Postsecondary Employment Outcomes',
    'qwi': 'Quarterly Workforce Indicators',
    'rhfs': 'Rental Housing Finance Survey',
    'sahie': 'Small Area Health Insurance Estimates',
    'saipe': 'Small Area Income and Poverty Estimates',
    'sbo': 'Survey of Business Owners',
    'sipp': 'Survey of Income and Program Participation',
    'zbp': 'ZIP Code Business Patterns',
}
_PROGRAM_PREFIXES = {
    'abs': 'Annual Business Survey',
    'ecn': 'Economic Census',
}

# A dataset's relevance is that of its title, path and keywords plus
# DESCRIPTION_WEIGHT times that of the whole entry including its
# description.  (FTS5's BM25 normalizes by the length of the whole
# entry, so scoring the short fields together with long descriptions
# would rank datasets largely by description length.)
DESCRIPTION_WEIGHT = 0.2

# A variable's relevance is divided by 1 + DEPTH_PENALTY * its depth in
# its table, so that a table's total (e.g. "Median household income")
# outranks its breakdowns (e.g. "Median household income -- Total: --
# With a mortgage").
DEPTH_PENALTY = 0.25

# Group relevance multipliers for ACS table conventions: allocation
# tables (B99...) describe imputation rather than the population, and
# race iterations (e.g. B19013A-I) repeat a base table (B19013) for one
# group, so rank both below the tables they accompany.
_GROUP_PRIORS = (
    (re.compile(r'[BC]99'), 0.5),
    (re.compile(r'[BC]\d{5}[A-I]$'), 0.9),
)

# Variable relevance multipliers by label: PUMS allocation flags (e.g.
# FHINCP for HINCP) say whether a value was imputed.
_VARIABLE_PRIORS = (
    (re.compile(r'allocation flag', re.IGNORECASE), 0.5),
)

# A variable's relevance is also scaled by its group's relevance to the
# query, from GROUP_WEIGHT (for a group that doesn't match) up to 1
# (for the best match), since group descriptions say what a table is
# about more directly than variable labels.  Group relevance comes from
# rank, 1 / (1 + GROUP_RANK_SCALE * rank), as BM25 scores for similar
# descriptions are too close together to tell them apart.
GROUP_WEIGHT = 0.5
GROUP_RANK_SCALE = 0.1


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _words(text: str) -> list[str]:
    return re.findall(r'\w+', text.lower())


def _fts_query(words: Sequence[str], match: str) -> str:
    # Quote each word so FTS5 operators and punctuation are literal.
    terms = [f'"{word}"' for word in words]
    return (' OR ' if match == 'any' else ' ').join(terms)


def _limited(frame: pd.DataFrame, limit: int | None) -> pd.DataFrame:
    return frame.head(limit) if limit is not None else frame


class _TextIndex:
    """An in-memory FTS5 index of rows of text columns, searched with
    BM25 ranking weighted per column.
    """

    def __init__(
            self,
            columns: Sequence[str],
            weights: Sequence[float],
            rows: Iterable[Sequence[str]],
    ) -> None:
        self.weights = ', '.join(str(float(weight)) for weight in weights)
        self.db = sqlite3.connect(':memory:', check_same_thread=False)
        self.db.execute(
            f'CREATE VIRTUAL TABLE docs USING fts5({", ".join(columns)}, '
            "tokenize='porter unicode61')")
        placeholders = ', '.join('?' * (len(columns) + 1))
        self.db.executemany(
            f'INSERT INTO docs(rowid, {", ".join(columns)}) '
            f'VALUES ({placeholders})',
            ((i, *row) for i, row in enumerate(rows)))

    def search(self, query: str, match: str = 'auto') -> list[tuple[int, float]]:
        """Return (row number, relevance) for each matching row, most
        relevant first.  See `MATCH_MODES` for `match`.
        """
        if match not in MATCH_MODES:
            raise ValueError(f'match must be one of {MATCH_MODES}, not {match!r}')
        words = _words(query)
        if not words:
            raise ValueError(f'No words to search for in {query!r}')
        results = self._search(_fts_query(words, 'any' if match == 'any' else 'all'))
        if not results and match == 'auto' and len(words) > 1:
            results = self._search(_fts_query(words, 'any'))
        return results

    def relevance(self, query: str) -> dict[int, float]:
        """The relevance to `query` of each row matching any of its
        words, by row number.
        """
        return dict(self._search(_fts_query(_words(query), 'any')))

    def _search(self, expression: str) -> list[tuple[int, float]]:
        # bm25() is lower for better matches; negate it as relevance.
        return [(row, -score) for row, score in self.db.execute(
            f'SELECT rowid, bm25(docs, {self.weights}) FROM docs '
            'WHERE docs MATCH ? ORDER BY 2', (expression,))]


# ---------------------------------------------------------------------------
# Datasets
# ---------------------------------------------------------------------------

def _path_text(path: Sequence[str]) -> str:
    """A dataset's API path components with the names of the programs
    they code for, e.g. 'acs acs5 American Community Survey ACS'.
    """
    names = []
    for code in path:
        if code in _PROGRAM_NAMES:
            names.append(_PROGRAM_NAMES[code])
        else:
            names.extend(name for prefix, name in _PROGRAM_PREFIXES.items()
                         if code.startswith(prefix))
    return ' '.join([*path, *names])


class DatasetIndex:
    """A search index of datasets, for `Catalog.search`."""

    def __init__(self, datasets: Iterable[Dataset]) -> None:
        self.datasets = list(datasets)
        names = [(dataset.title or '', _path_text(dataset.c_dataset or []),
                  ' '.join(dataset.keyword or []))
                 for dataset in self.datasets]
        self.names = _TextIndex(('title', 'path', 'keywords'), (10, 6, 2),
                                names)
        self.index = _TextIndex(
            ('title', 'path', 'keywords', 'description'), (10, 6, 2, 1),
            [(*row, dataset.description or '')
             for row, dataset in zip(names, self.datasets, strict=True)])

    def search(
            self,
            query: str,
            *,
            vintage: int | Iterable[int] | None = None,
            latest: bool = False,
            match: str = 'auto',
            limit: int | None = 20,
    ) -> pd.DataFrame:
        """See `Catalog.search`."""
        if vintage is not None:
            vintages = {vintage} if isinstance(vintage, int) else set(vintage)
        matches = self.index.search(query, match)
        name_relevance = self.names.relevance(query)
        hits = []
        for row, relevance in matches:
            dataset = self.datasets[row]
            if vintage is None or dataset.c_vintage in vintages:
                hits.append((name_relevance.get(row, 0) +
                             DESCRIPTION_WEIGHT * relevance, dataset))
        if latest:
            # Keep the newest vintage of each API path (e.g. "acs/acs5").
            newest: dict[tuple[str, ...], tuple[float, Dataset]] = {}
            for relevance, dataset in hits:
                path = tuple(dataset.c_dataset or ())
                if (path not in newest or (dataset.c_vintage or 0) >
                        (newest[path][1].c_vintage or 0)):
                    newest[path] = (relevance, dataset)
            hits = list(newest.values())
        # Most relevant first; among equals, the newest.
        hits.sort(key=lambda hit: (-round(hit[0], 6), -(hit[1].c_vintage or 0)))
        frame = pd.DataFrame(
            [(dataset.c_vintage, '/'.join(dataset.c_dataset or []),
              dataset.title, round(relevance, 3))
             for relevance, dataset in hits],
            columns=['vintage', 'path', 'title', 'score'])
        frame['vintage'] = frame['vintage'].astype('Int64')
        frame['dataset'] = pd.Series([dataset for _, dataset in hits],
                                     dtype=object)
        return _limited(frame, limit)


# ---------------------------------------------------------------------------
# Groups
# ---------------------------------------------------------------------------

def _group_prior(name: str) -> float:
    for pattern, prior in _GROUP_PRIORS:
        if pattern.match(name):
            return prior
    return 1.0


class GroupIndex:
    """A search index of a dataset's groups, for
    `Dataset.search_groups`.
    """

    def __init__(self, groups: dict[str, Group]) -> None:
        self.groups = list(groups.values())
        self.index = _TextIndex(
            ('name', 'description', 'universe'), (2, 10, 1),
            [(group.name, group.description or '', group.universe or '')
             for group in self.groups])

    def _hits(self, query: str, match: str) -> list[tuple[float, Group]]:
        hits = [(relevance * _group_prior(self.groups[row].name),
                 self.groups[row])
                for row, relevance in self.index.search(query, match)]
        hits.sort(key=lambda hit: (-hit[0], hit[1].name))
        return hits

    def relevance(self, query: str, match: str = 'auto') -> dict[str, float]:
        """Each matching group's relevance to `query`, from 1 for the
        best matches down towards 0, by rank (see GROUP_RANK_SCALE).
        Groups that score the same share a rank.
        """
        ranks: dict[str, float] = {}
        rank, previous = -1, None
        for relevance, group in self._hits(query, match):
            if relevance != previous:
                rank, previous = rank + 1, relevance
            ranks[group.name] = 1 / (1 + GROUP_RANK_SCALE * rank)
        return ranks

    def search(
            self,
            query: str,
            *,
            match: str = 'auto',
            limit: int | None = 20,
    ) -> pd.DataFrame:
        """See `Dataset.search_groups`."""
        frame = pd.DataFrame(
            [(group.name, group.description, group.universe,
              round(relevance, 3))
             for relevance, group in self._hits(query, match)],
            columns=['group', 'description', 'universe', 'score'])
        return _limited(frame, limit)


# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

def _label_text(label: str) -> str:
    """'Estimate!!Total:!!Male:' -> 'Estimate Total Male'."""
    return ' '.join(part.strip(' :') for part in label.split('!!'))


def _label_depth(label: str) -> int:
    """How far below its table's total a variable is: 'Estimate!!Total:'
    and 'Estimate!!Median age --!!Total:' are 0, 'Estimate!!Total:!!Male:'
    is 1.
    """
    # The first part is the statistic ("Estimate", "Margin of Error"),
    # and parts ending in "--" head the rows below them.
    parts = [part for part in label.split('!!')[1:]
             if part.strip(' :') and not part.rstrip().endswith('--')]
    return max(len(parts) - 1, 0)


def _attribute_names(variables: dict[str, Variable]) -> set[str]:
    """Variables listed as another's attributes: margins of error and
    annotations (e.g. B19013_001M and B19013_001EA for B19013_001E).
    Some datasets list them as variables too.
    """
    return {name.strip() for variable in variables.values()
            for name in variable.attributes.split(',') if name.strip()}


def _variable_prior(label: str) -> float:
    for pattern, prior in _VARIABLE_PRIORS:
        if pattern.search(label):
            return prior
    return 1.0


class VariableIndex:
    """A search index of a dataset's variables, for
    `Dataset.search_variables`.
    """

    def __init__(self, variables: dict[str, Variable]) -> None:
        skipped = _GEOGRAPHY_VARIABLES | _attribute_names(variables)
        self.names = [name for name in variables if name not in skipped]
        self.variables = [variables[name] for name in self.names]
        # Each variable's relevance multiplier from its depth and label.
        self.priors = [_variable_prior(variable.label) /
                       (1 + DEPTH_PENALTY * _label_depth(variable.label))
                       for variable in self.variables]
        self.index = _TextIndex(
            ('name', 'label', 'concept', 'grp'), (1, 4, 3, 2),
            [(name, _label_text(variable.label), variable.concept or '',
              variable.group or '')
             for name, variable in zip(self.names, self.variables, strict=True)])

    def search(
            self,
            query: str,
            *,
            group: str | None = None,
            match: str = 'auto',
            limit: int | None = 20,
            group_relevance: dict[str, float] | None = None,
    ) -> pd.DataFrame:
        """See `Dataset.search_variables`.  `group_relevance` is each
        group's relevance to `query`, from `GroupIndex.relevance`.
        """
        hits = []
        for row, relevance in self.index.search(query, match):
            variable = self.variables[row]
            if group is not None and variable.group != group:
                continue
            relevance *= self.priors[row]
            if group_relevance is not None:
                relevance *= GROUP_WEIGHT + (1 - GROUP_WEIGHT) * group_relevance.get(
                    variable.group, 0)
            hits.append((relevance, row))
        hits.sort(key=lambda hit: (-hit[0], self.names[hit[1]]))
        frame = pd.DataFrame(
            [(self.names[row], variable.label, variable.concept,
              variable.group, round(relevance, 3))
             for relevance, row in hits
             for variable in [self.variables[row]]],
            columns=['variable', 'label', 'concept', 'group', 'score'])
        return _limited(frame, limit)


def search_variables_across(
        datasets: Iterable[Dataset],
        query: str,
        *,
        match: str = 'auto',
        limit: int | None = 20,
) -> pd.DataFrame:
    """Search the variables of several datasets at once.

    This fetches each dataset's variables and groups, so pass a short
    list, e.g. one vintage's ACS products.  Scores are only roughly
    comparable between datasets, since each is ranked against its own
    variables.  With async clients, `await dataset.aload()` on each
    first.

    Args:
        datasets: The datasets to search.
        query: The words to search for.
        match: As for `Dataset.search_variables`.
        limit: How many results to return in all; None for all.

    Returns:
        The best matches from all the datasets, best first, with the
        columns of `Dataset.search_variables` plus each dataset's
        vintage, path and the `Dataset` itself (dataset).

    Raises:
        ValueError: `query` has no words, or `match` is invalid.
    """
    frames = []
    for dataset in datasets:
        frame = dataset.search_variables(query, match=match, limit=limit)
        frame.insert(0, 'vintage', dataset.c_vintage)
        frame.insert(1, 'path', '/'.join(dataset.c_dataset or []))
        frame['dataset'] = pd.Series([dataset] * len(frame), dtype=object)
        frames.append(frame)
    if not frames:
        return pd.DataFrame(columns=['vintage', 'path', 'variable', 'label',
                                     'concept', 'group', 'score', 'dataset'])
    frame = pd.concat(frames, ignore_index=True).sort_values(
        'score', ascending=False, ignore_index=True, kind='stable')
    frame['vintage'] = frame['vintage'].astype('Int64')
    return _limited(frame, limit)
