"""Special values: numeric codes some Census programs put in data
fields in place of numbers, with the annotation shown for each in the
field's annotation column (e.g. B19013_001EA for B19013_001E).

The codes are program-specific.  `SPECIAL_VALUES_BY_PROGRAM` maps a
program -- the first element of a dataset's `c_dataset`, e.g. "acs" or
"dec" -- to its codes; add an entry to handle another program.
Programs without an entry have no special values: the economic
programs (e.g. County Business Patterns), for example, report
suppression and quality in separate flag fields instead.
"""
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from uscensus.data.wrappers import Dataset


@dataclass(frozen=True)
class SpecialValue:
    code: int
    annotation: str
    meaning: str


# The ACS margin of error of an estimate controlled to an independent
# population or housing estimate, which may be treated as zero.
CONTROLLED_MOE = -555555555

# https://www.census.gov/data/developers/data-sets/acs-1year/notes-on-acs-estimate-and-annotation-values.html
ACS_SPECIAL_VALUES = (
    SpecialValue(-666666666, '-',
                 'The estimate could not be computed because there were an '
                 'insufficient number of sample observations, or (for a ratio '
                 'of medians) a median falls in an open-ended interval.'),
    SpecialValue(-999999999, 'N',
                 'The estimate or margin of error cannot be displayed because '
                 'there were an insufficient number of sample cases in the '
                 'selected geographic area.'),
    SpecialValue(-888888888, '(X)',
                 'The estimate or margin of error is not applicable or not '
                 'available.'),
    SpecialValue(-222222222, '**',
                 'The margin of error could not be computed because there '
                 'were an insufficient number of sample observations.'),
    SpecialValue(-333333333, '***',
                 'The margin of error could not be computed because the '
                 'median falls in the lowest or highest interval of an '
                 'open-ended distribution.'),
    SpecialValue(CONTROLLED_MOE, '*****',
                 'A margin of error is not appropriate because the estimate '
                 'is controlled to an independent population or housing '
                 'estimate; the margin of error may be treated as zero.'),
)

# The decennial census publishes no list of codes; this is the one seen
# in 2020 DHC data (e.g. P13 median age, annotation "-"), with the
# meaning data.census.gov gives for "-".  Its other jam values are
# top-coded positive numbers (e.g. 115.1 for "115 or more").
DECENNIAL_SPECIAL_VALUES = (
    SpecialValue(-666666666, '-',
                 'The statistic could not be computed because there were an '
                 'insufficient number of observations.'),
)

SPECIAL_VALUES_BY_PROGRAM: dict[str, tuple[SpecialValue, ...]] = {
    'acs': ACS_SPECIAL_VALUES,
    'dec': DECENNIAL_SPECIAL_VALUES,
}


def special_values(dataset: 'Dataset') -> dict[int, SpecialValue]:
    """The special values that may appear in `dataset`'s numeric fields,
    by code.  Microdata (e.g. ACS PUMS) has none: its codes are listed
    with each variable's values.
    """
    if dataset.c_isMicrodata or not dataset.c_dataset:
        return {}
    program = dataset.c_dataset[0]
    return {value.code: value
            for value in SPECIAL_VALUES_BY_PROGRAM.get(program, ())}
