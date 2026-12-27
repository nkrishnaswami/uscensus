"""Tabulating microdata records with replicate weights, for the margins
of error of `TabulationQueryBuilder.with_moe`.

The Census Data API tabulates microdata only with the main weights, so
margins of error need the records themselves: each tabulation is
repeated with each of the 80 replicate weights, as the ACS PUMS
handbook describes (see `uscensus.data.moe.replicate_moe`).

The API's own tabulation gives the layout and a check: the records,
tabulated here with the main weight, have to reproduce it.
"""
from collections.abc import Hashable, Sequence

import numpy as np
import pandas as pd

from uscensus.data.moe import replicate_moe
from uscensus.util.errors import CensusError

# The ACS has 80 replicates of each weight, e.g. PWGTP1 to PWGTP80.
REPLICATES = 80

# The variables that identify a record, by weight: a person, or a
# housing unit.  The API leaves out records in which a requested
# variable is blank, so asking for the person number with the housing
# unit weight would lose the vacant units.
RECORD_KEYS = {
    'PWGTP': ['SERIALNO', 'SPORDER'],
    'WGTP': ['SERIALNO'],
}

# How far the API's averages, which are whole numbers, may be from ones
# computed here.
_AVERAGE_TOLERANCE = 1


def replicate_names(weight: str) -> list[str]:
    """The names of a weight's replicates."""
    return [f'{weight}{number}' for number in range(1, REPLICATES + 1)]


def record_fields(weight: str, variables: Sequence[str],
                  limit: int) -> list[list[str]]:
    """The variables to request, at most `limit` at a time, to get the
    records' `variables`, weight and replicate weights.  Each request
    has the record's keys, to join them.
    """
    keys = RECORD_KEYS[weight]
    replicates = replicate_names(weight)
    fields = list(dict.fromkeys([*keys, *variables, weight]))
    room = limit - len(fields)
    requests = [fields + replicates[:room]]
    size = limit - len(keys)
    requests += [keys + replicates[start:start + size]
                 for start in range(room, REPLICATES, size)]
    return requests


def read_records(data: list[list[str]], weight: str) -> pd.DataFrame:
    """Records from the API's response, with integer weights."""
    df = pd.DataFrame(data[1:], columns=data[0])
    # The API repeats the variables used as predicates.
    df = df.loc[:, ~df.columns.duplicated()]
    weights = [name for name in [weight, *replicate_names(weight)]
               if name in df.columns]
    return df.astype(dict.fromkeys(weights, 'int32'))


def join_records(frames: Sequence[pd.DataFrame], weight: str) -> pd.DataFrame:
    """Join the records from the requests of `record_fields`."""
    keys = RECORD_KEYS[weight]
    first, *others = frames
    for other in others:
        new = [column for column in other.columns
               if column in keys or column not in first.columns]
        # A housing unit is repeated for each of its people when a
        # predicate is on people.
        first = first.merge(other[new].drop_duplicates(keys), on=keys,
                            how='left', validate='many_to_one')
    if first.isna().any(axis=None):
        raise CensusError('The microdata records of separate requests do '
                          'not match')
    return first


def _tuple(label: Hashable) -> tuple:
    return label if isinstance(label, tuple) else (label,)


def tabulate_with_moe(
        records: pd.DataFrame,
        weight: str,
        average: str | None,
        layout: pd.DataFrame,
        rows: Sequence[str],
        cols: Sequence[str],
) -> pd.DataFrame:
    """Tabulate records with the main and replicate weights.

    Args:
        records: The records, with the columns `rows` and `cols`
            (missing where a record is in no category).
        weight: The weight's name.
        average: The variable to average, or None to count.
        layout: The API's tabulation, indexed by `rows`, with a column
            for each combination of `cols`.
        rows: The row variables.
        cols: The column variables.

    Returns:
        The estimates and their margins of error.
    """
    names = [weight, *replicate_names(weight)]
    dimensions = [*rows, *cols]
    keys = [records[name] for name in dimensions]
    # The API's columns for an average end with 'average'.
    cells = pd.MultiIndex.from_tuples(
        [(*(_tuple(row) if rows else ()),
          *(_tuple(col)[:len(cols)] if cols else ()))
         for row in layout.index for col in layout.columns],
        names=dimensions)

    def total(weights: pd.DataFrame) -> np.ndarray:
        sums = weights.groupby(keys, sort=False).sum()
        if len(dimensions) == 1:
            sums.index = pd.MultiIndex.from_arrays([sums.index],
                                                   names=dimensions)
        return sums.reindex(cells, fill_value=0).to_numpy()

    values = total(records[names])
    published = layout.to_numpy(dtype=float)
    if average is not None:
        weighted = records[names].mul(
            pd.to_numeric(records[average]), axis=0)
        # An empty cell has no average.
        with np.errstate(divide='ignore', invalid='ignore'):
            values = np.where(values == 0, np.nan, total(weighted) / values)
    values = values.reshape(*published.shape, len(names))
    estimates, replicates = values[..., 0], values[..., 1:]
    if not np.allclose(estimates, published, rtol=0, equal_nan=True,
                       atol=0 if average is None else _AVERAGE_TOLERANCE):
        raise CensusError(
            "The microdata records do not add up to the Census Data API's "
            'tabulation, so its margins of error cannot be computed')
    moes = replicate_moe(estimates, replicates)
    measures = {'estimate': estimates, 'moe': moes}
    if not cols:
        return pd.DataFrame({name: table[:, 0]
                             for name, table in measures.items()},
                            index=layout.index)
    return pd.concat(
        {name: pd.DataFrame(table, index=layout.index, columns=layout.columns)
         for name, table in measures.items()}, axis=1, names=['MEASURE'])
