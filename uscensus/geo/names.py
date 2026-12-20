"""Match the names of places, county subdivisions and counties, as
people write them, to Census codes.

Names in other sources rarely match the Census Bureau's exactly: "St.
Albans" for "Saint Albans town", "LaSalle" for "La Salle Parish", "Dona
Ana" for "Doña Ana County", "King & Queen" for "King and Queen
County", "City of Caro" for "Caro city", or a variant spelling such as
"Enosburgh" for "Enosburg".  `match_names` matches a DataFrame of
names, within their states and (optionally) counties, to a table of
codes such as `uscensus.geo.codes.get_county_subdivision_codes`,
`get_place_codes`, `get_gnis_codes` or `uscensus.geo.get_county_codes`,
trying in turn:

 1. `'exact'`: the same name, ignoring case.
 2. `'normalized'`: the same name after normalizing it with
    `normalize_name`, with or without its descriptor ("city",
    "charter township", "County", "CDP", ...), so "Jersey City" matches
    "Jersey City city".
 3. `'compact'`: the same normalized name ignoring spaces ("LaSalle",
    "La Salle").
 4. `'fuzzy'`: the most similar normalized names, by `difflib`'s
    similarity ratio, if at least `cutoff`.

The first step with any match decides.  A name that matches several
places or subdivisions equally well (e.g. Michigan's "Coloma city" and
"Coloma charter township") is left `'ambiguous'`, unless its own
descriptor ("Coloma Township") or the `prefer` argument picks one;
`find_names` lists the candidates for one name.

A county that doesn't match, or a name that isn't in the given county,
falls back to the whole state; the `scope` column says which was used.
"""
from __future__ import annotations

import difflib
import re
import unicodedata
from collections import defaultdict
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from collections.abc import Hashable, Iterable, Sequence

# The default similarity (difflib's ratio, 0 to 1) for a fuzzy match.
# 0.85 accepts a letter or two's difference in a typical name
# ("enosburgh"/"enosburg" is 0.94, "moultonboro"/"moultonborough" 0.88)
# but not different names with a shared stem ("lima"/"lyman" is 0.67).
DEFAULT_CUTOFF = 0.85

# Legal and statistical area descriptions that end names in the
# reference files, GNIS and county lists, longest first so that e.g.
# "charter township" wins over "township".  Only one is removed, so
# "Cañon City city" becomes "canon city".
_DESCRIPTORS = sorted([
    'barrio pueblo', 'barrio', 'borough', 'ccd', 'cdp', 'census area',
    'census subarea', 'charter township', 'city and borough', 'city',
    'comunidad', 'consolidated government', 'corporation', 'county',
    'district', 'gore', 'grant', 'location', 'metro government',
    'metro township', 'metropolitan government', 'municipality',
    'municipio', 'parish', 'plantation', 'precinct', 'purchase',
    'subdistrict', 'town', 'township', 'unified government',
    'unorganized territory', 'urban county', 'ut', 'village',
    'zona urbana',
], key=len, reverse=True)

# Descriptions that begin names, as in GNIS's civil features ("City of
# Caro", "Township of Coloma") and many local lists.
_PREFIXES = sorted([
    'borough of', 'charter township of', 'city and county of', 'city of',
    'county of', 'municipality of', 'plantation of', 'town of',
    'township of', 'village of',
], key=len, reverse=True)

# Abbreviations written either way.
_ABBREVIATIONS = {
    'ft': 'fort', 'mt': 'mount', 'pt': 'point', 'st': 'saint',
    'ste': 'sainte',
}

# The columns that identify a place or subdivision, in the order tried:
# a place in several counties has a row for each, and so does a GNIS
# feature, but they're one candidate.
_ID_COLUMNS = (('GEOID',), ('STATEFP', 'CENSUS_CODE'), ('GNIS_ID',))


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

class _Name:
    """A name's normalized forms: `full`, with its descriptor; `base`,
    without; `compact`, `base` without spaces; and `descriptor`.
    """

    def __init__(self, name: str) -> None:
        text = unicodedata.normalize('NFKD', str(name))
        text = ''.join(c for c in text if not unicodedata.combining(c))
        text = text.casefold().replace('&', ' and ')
        # "(balance)", GNIS's "(CA)" for census areas, ...
        text = re.sub(r'\([^)]*\)', ' ', text)
        # "O'Lakes", "L'Anse", "St."
        text = re.sub(r"['’`.]", '', text)
        words = re.sub(r'[^a-z0-9]+', ' ', text).split()
        words = [_ABBREVIATIONS.get(word, word) for word in words]
        self.full = ' '.join(words)
        self.descriptor = ''
        base = self.full
        for prefix in _PREFIXES:
            if base.startswith(prefix + ' '):
                self.descriptor = prefix.removesuffix(' of')
                base = base[len(prefix) + 1:]
                break
        else:
            for descriptor in _DESCRIPTORS:
                if base.endswith(' ' + descriptor):
                    self.descriptor = descriptor
                    base = base[:-len(descriptor) - 1]
                    break
        self.base = base
        self.compact = base.replace(' ', '')

    def normalized_keys(self) -> set[str]:
        return {self.full, self.base}

    def compact_keys(self) -> set[str]:
        return {self.full.replace(' ', ''), self.compact}


def normalize_name(name: str) -> str:
    """Normalize a place, subdivision or county name for comparison.

    It removes accents, case, punctuation and one descriptor ("city",
    "charter township", "County", "CDP", "City of", ...), writes "&" as
    "and" and spells out "St", "Ste", "Mt", "Ft" and "Pt".

    Example:
        ```python
        normalize_name('St. Mary’s County')    # 'saint marys'
        normalize_name('Doña Ana County')      # 'dona ana'
        normalize_name('City of Caro')         # 'caro'
        ```
    """
    return _Name(name).base


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------

class _Candidates:
    """The best-matching rows for a name: their positions in the codes
    table, how they matched, and the score.
    """

    def __init__(self, rows: list[int], match: str, score: float) -> None:
        self.rows = rows
        self.match = match
        self.score = score


class _Index:
    """Lookups by state over a codes table's names."""

    def __init__(self, codes: pd.DataFrame, name_column: str) -> None:
        self.names = [_Name(n) for n in codes[name_column]]
        states = (codes['STATEFP'] if 'STATEFP' in codes
                  else pd.Series('', index=codes.index))
        self.states = list(states)
        self.exact: dict[tuple, list[int]] = defaultdict(list)
        self.normalized: dict[tuple, list[int]] = defaultdict(list)
        self.compact: dict[tuple, list[int]] = defaultdict(list)
        self.by_state: dict[str, list[int]] = defaultdict(list)
        for i, (raw, name, state) in enumerate(
                zip(codes[name_column], self.names, self.states)):
            for st in (state, None):
                self.exact[st, str(raw).casefold().strip()].append(i)
                for key in name.normalized_keys():
                    self.normalized[st, key].append(i)
                for key in name.compact_keys():
                    self.compact[st, key].append(i)
            self.by_state[state].append(i)

    def scope(self, state: str | None) -> list[int]:
        if state is None:
            return list(range(len(self.names)))
        return self.by_state.get(state, [])

    def find(
            self,
            name: str,
            state: str | None,
            allowed: set[int] | None,
            cutoff: float,
    ) -> _Candidates | None:
        """The rows matching `name` best, in `state` (any if None) and
        among `allowed` rows (any if None).
        """
        query = _Name(name)

        def keep(rows: Iterable[int]) -> list[int]:
            return sorted({r for r in rows if allowed is None or r in allowed})

        exact = keep(self.exact.get((state, str(name).casefold().strip()), []))
        if exact:
            return _Candidates(exact, 'exact', 1.0)
        rows = keep(r for key in query.normalized_keys()
                    for r in self.normalized.get((state, key), []))
        if rows:
            return _Candidates(rows, 'normalized', 1.0)
        rows = keep(r for key in query.compact_keys()
                    for r in self.compact.get((state, key), []))
        if rows:
            return _Candidates(rows, 'compact', 1.0)
        scope = keep(self.scope(state))
        by_compact: dict[str, list[int]] = defaultdict(list)
        for r in scope:
            by_compact[self.names[r].compact].append(r)
        close = difflib.get_close_matches(query.compact, list(by_compact),
                                          n=5, cutoff=cutoff)
        if not close:
            return None
        ratios = {c: difflib.SequenceMatcher(None, query.compact, c).ratio()
                  for c in close}
        best = max(ratios.values())
        rows = sorted(r for c, ratio in ratios.items() if ratio == best
                      for r in by_compact[c])
        return _Candidates(rows, 'fuzzy', best)


class _Matcher:
    """Matches names to a codes table, within states and counties."""

    def __init__(self, codes: pd.DataFrame, cutoff: float) -> None:
        self.codes = codes.reset_index(drop=True)
        self.cutoff = cutoff
        name_column = 'NAMELSAD' if 'NAMELSAD' in codes else 'NAME'
        self.index = _Index(self.codes, name_column)
        self.ids = self._ids()
        self.counties: _Index | None = None
        self.county_rows: dict[tuple[str, str], set[int]] = defaultdict(set)
        if 'COUNTYFP' in self.codes and 'STATEFP' in self.codes:
            for i, key in enumerate(zip(self.codes['STATEFP'],
                                        self.codes['COUNTYFP'])):
                self.county_rows[key].add(i)
            if 'COUNTY_NAME' in self.codes:
                self.county_table = (
                    self.codes[['STATEFP', 'COUNTYFP', 'COUNTY_NAME']]
                    .drop_duplicates().reset_index(drop=True))
                self.counties = _Index(self.county_table, 'COUNTY_NAME')

    def _ids(self) -> list[Hashable]:
        for columns in _ID_COLUMNS:
            if all(c in self.codes for c in columns):
                ids = self.codes[list(columns)].astype(str).agg('|'.join,
                                                                axis=1)
                if 'CENSUS_CODE' in columns:
                    # Features without a Census code are their own.
                    empty = self.codes['CENSUS_CODE'] == ''
                    ids[empty] = 'gnis|' + self.codes.loc[empty, 'GNIS_ID']
                return list(ids)
        return list(self.codes.index)

    def _county_rows(self, state: str | None,
                     county: object) -> set[int] | None:
        """The rows in `county` (a FIPS code or name), or None if it
        can't be resolved.
        """
        if state is None or _missing(county):
            return None
        county = str(county).strip()
        if re.fullmatch(r'\d{3}', county):
            return self.county_rows.get((state, county))
        if self.counties is None:
            return None
        found = self.counties.find(county, state, None, self.cutoff)
        if found is None:
            return None
        rows: set[int] = set()
        for r in found.rows:
            rows |= self.county_rows[state,
                                     self.county_table['COUNTYFP'][r]]
        return rows

    def candidates(
            self,
            name: str,
            state: str | None,
            county: object,
    ) -> tuple[_Candidates | None, str]:
        """The best candidates for `name`, and the scope searched."""
        allowed = self._county_rows(state, county)
        if allowed:
            found = self.index.find(name, state, allowed, self.cutoff)
            if found is not None:
                return found, 'county'
        scope = 'state' if state is not None else 'all'
        return self.index.find(name, state, None, self.cutoff), scope

    def distinct(self, rows: list[int]) -> list[int]:
        """One row per place, subdivision or feature."""
        seen: dict[Hashable, int] = {}
        for r in rows:
            seen.setdefault(self.ids[r], r)
        return list(seen.values())

    def choose(self, name: str, rows: list[int],
               prefer: Sequence[str]) -> list[int]:
        """Narrow tied candidates by the name's own descriptor, then by
        `prefer`.
        """
        descriptor = _Name(name).descriptor
        if descriptor and len(rows) > 1:
            # "Township" also picks out a "charter township".
            same = [r for r in rows
                    if (d := self.index.names[r].descriptor) == descriptor
                    or d.endswith(' ' + descriptor)]
            rows = same or rows
        if prefer and len(rows) > 1:
            order = [_Name(f'x {p}').descriptor or p for p in prefer]

            def rank(r: int) -> int:
                d = self.index.names[r].descriptor
                return order.index(d) if d in order else len(order)

            best = min(rank(r) for r in rows)
            rows = [r for r in rows if rank(r) == best]
        return rows


def _missing(value: object) -> bool:
    return value is None or (isinstance(value, float) and pd.isna(value)) \
        or str(value).strip() == ''


def _state_fips(value: object) -> str | None:
    """A state's FIPS code from its code or postal abbreviation; ''
    for an invalid one.
    """
    from uscensus.geo.tigerweb import _STATE_FIPS

    if _missing(value):
        return None
    text = str(value).strip()
    if re.fullmatch(r'\d{1,2}', text):
        return text.zfill(2)
    return _STATE_FIPS.get(text.upper(), '')


def match_names(
        names: pd.DataFrame,
        codes: pd.DataFrame,
        *,
        name: str = 'name',
        state: str | None = 'state',
        county: str | None = None,
        prefer: Sequence[str] = (),
        cutoff: float = DEFAULT_CUTOFF,
) -> pd.DataFrame:
    """Match each row's name, in its state and county, to `codes`.

    Args:
        names: The names to match, with their states (and counties).
        codes: The table to match against, with `NAME` (or `NAMELSAD`)
            and `STATEFP` columns, and `COUNTYFP` and `COUNTY_NAME` to
            match within counties; e.g. from
            `uscensus.geo.codes.get_county_subdivision_codes`.
        name: The column of `names` with the names.
        state: The column with the states (FIPS codes or postal
            abbreviations), or None to match across all of `codes`. A
            missing state matches across all of `codes` too.
        county: The column with the counties (FIPS codes or names), if
            any. A county that doesn't match, or that doesn't have the
            name, is ignored.
        prefer: Descriptors in order of preference, to choose between
            equally good candidates, e.g. `('city', 'village', 'town',
            'charter township', 'township')`.
        cutoff: The lowest similarity (0 to 1) for a fuzzy match.

    Returns:
        A DataFrame with the index of `names` and, for each name, the
        matched row's columns from `codes` (missing if unmatched or
        ambiguous), and:

         * `match`: `'exact'`, `'normalized'`, `'compact'`, `'fuzzy'`,
           `'ambiguous'` or `'none'`.
         * `score`: the similarity, 1.0 unless fuzzy.
         * `candidates`: the number of equally good candidates.
         * `scope`: where the name was found: `'county'`, `'state'` or
           `'all'`.

    Example:
        ```python
        towns = pd.DataFrame({'st': ['VT', 'MI'],
                              'county': ['Franklin', 'Tuscola'],
                              'town': ['St. Albans', 'Caro']})
        cousubs = get_county_subdivision_codes(client)
        matched = match_names(towns, cousubs, name='town', state='st',
                              county='county')
        towns.join(matched[['GEOID', 'NAME', 'match']])
        ```
    """
    matcher = _Matcher(codes, cutoff)
    records = []
    for value, st, co in zip(
            names[name],
            names[state] if state is not None else [None] * len(names),
            names[county] if county is not None else [None] * len(names)):
        record = {'match': 'none', 'score': float('nan'), 'candidates': 0,
                  'scope': None, 'row': None}
        fips = _state_fips(st)
        if not _missing(value) and fips != '':
            found, scope = matcher.candidates(str(value), fips, co)
            if found is not None:
                rows = matcher.choose(str(value), matcher.distinct(found.rows),
                                      prefer)
                record.update(score=found.score, candidates=len(rows),
                              scope=scope)
                if len(rows) == 1:
                    record.update(match=found.match, row=rows[0])
                else:
                    record['match'] = 'ambiguous'
        records.append(record)
    meta = pd.DataFrame.from_records(records, index=names.index)
    matched = matcher.codes.reindex(meta['row'].tolist())
    matched.index = names.index
    return pd.concat([matched, meta.drop(columns='row')], axis=1)


def find_names(
        codes: pd.DataFrame,
        name: str,
        *,
        state: str | None = None,
        county: str | None = None,
        cutoff: float = 0.6,
        limit: int = 10,
) -> pd.DataFrame:
    """List the rows of `codes` that best match one name, best first:
    for looking up a name, or resolving an ambiguous match.

    Unlike `match_names`, it lists the candidates from every step
    (exact, normalized, compact and fuzzy), with a lower default
    `cutoff`.

    Args:
        codes: The table to search, as for `match_names`.
        name: The name to look up.
        state: The state (FIPS code or postal abbreviation), if known.
        county: The county (FIPS code or name), if known: candidates in
            it come first.
        cutoff: The lowest similarity (0 to 1) for a fuzzy candidate.
        limit: The most rows to return.

    Returns:
        The best-matching rows of `codes`, with `match`, `score` and
        `in_county` columns.
    """
    matcher = _Matcher(codes, cutoff)
    fips = _state_fips(state)
    if fips == '':
        raise ValueError(f'Invalid state {state!r}')
    query = _Name(name)
    in_county = matcher._county_rows(fips, county) or set()
    order = {'exact': 0, 'normalized': 1, 'compact': 2, 'fuzzy': 3}
    scored: dict[int, tuple[str, float]] = {}
    found = matcher.index.find(name, fips, None, cutoff)
    if found is not None:
        for r in found.rows:
            scored[r] = (found.match, found.score)
    for r in matcher.index.scope(fips):
        if r in scored:
            continue
        ratio = difflib.SequenceMatcher(
            None, query.compact, matcher.index.names[r].compact).ratio()
        if ratio >= cutoff:
            scored[r] = ('fuzzy', ratio)
    ranked = sorted(matcher.distinct(list(scored)), key=lambda r: (
        r not in in_county, order[scored[r][0]], -scored[r][1]))[:limit]
    result = matcher.codes.iloc[ranked].copy()
    result['match'] = [scored[r][0] for r in ranked]
    result['score'] = [scored[r][1] for r in ranked]
    result['in_county'] = [r in in_county for r in ranked]
    return result.reset_index(drop=True)
