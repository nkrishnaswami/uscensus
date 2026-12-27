"""Margins of error for ACS estimates: their reliability and tests of
the differences between them, by chapter 7 of the Census Bureau's ACS
handbook,
[Understanding Error and Determining Statistical Significance](https://www.census.gov/content/dam/Census/library/publications/2018/acs/acs_general_handbook_2018_ch07.pdf),
and margins of error for estimates derived from them, by chapter 8,
[Calculating Measures of Error for Derived Estimates](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch08.pdf).

ACS margins of error (fields ending in M, e.g. B19013_001M for
B19013_001E) are published at the 90 percent confidence level.  The
functions here take and return margins at that level; use
`rescale_moe` for another one.  Each works element by element on
numbers, NumPy arrays or pandas Series, except `moe_sum`, which
combines a collection of margins, and `period_overlap`.

The functions of two estimates take the estimates first and their
margins only by keyword (e.g. `moe1=` and `moe2=`, or
`numerator_moe=` and `denominator_moe=`): with four numbers in a row,
an estimate followed by its own margin would give a plausible but
wrong result.

Compare estimates for periods of the same length (e.g. two 5-year
estimates, not a 1-year estimate with a 5-year one), and prefer
periods that do not overlap: consecutive 5-year estimates share 4 of
their 5 years.  For overlapping periods, give `difference_z_score` and
`significant_difference` the fraction of shared years from
`period_overlap`.

Estimates of some years are not comparable even so, whatever the test
says (handbook chapter 4):

 * Numbers of people or housing units through 2009 are controlled to
   the 2000 census, and those from 2010 on to later censuses (for the
   5-year estimates, from 2006-2010).  Percentages and medians are generally
   comparable across the change.
 * Questions change.  Those on labor force participation and weeks
   worked changed in 2008, so compare earlier estimates with caution,
   and those on disability changed so much that earlier estimates should
   not be compared.  `uscensus.data.history` shows changes to a table's
   variables, but not to the questions behind them.

Margins measure only sampling error.  For signs of other error, tables
B98001 (housing units selected and interviewed), B98011 to B98014
(coverage rates) and B98021 and B98022 (response rates) can be queried
as any other, though each only for some geographies.  Those whose
numbers begin with B99 have the share of answers that were allocated.

The approximations for derived estimates ignore the covariance between
the estimates combined, so a derived margin can be larger or smaller
than one computed directly, and the difference grows with the number of
estimates.  Prefer a published table that already has the combination
(e.g. a collapsed table or a data profile) when there is one.  For some
tables of 5-year estimates, `uscensus.data.replicates` gives exact
margins; the Census Bureau advises it when combining more than four.

A margin of error of -555555555 (annotation "*****") marks an estimate
controlled to an independent estimate, whose margin may be treated as
zero.  `QueryBuilder` returns it as 0, so sums including it are not
NaN; its other special values become NaN.

Example:
    Never-married women in three northern Virginia jurisdictions, and
    their share of all women, as in the handbook's examples 1 and 3:

    ```python
    never_married = df['B12001_012E'].sum()
    never_married_moe = moe_sum(df['B12001_012M'])
    women = df['B12001_011E'].sum()
    women_moe = moe_sum(df['B12001_011M'])
    share = never_married / women
    share_moe = moe_proportion(never_married, women,
                               numerator_moe=never_married_moe,
                               denominator_moe=women_moe)
    ```

    To combine geographies by group, aggregate the margins with
    `moe_sum`:

    ```python
    df.groupby('REGION').agg(estimate=('B01003_001E', 'sum'),
                             moe=('B01003_001M', moe_sum))
    ```
"""
import math
from collections.abc import Iterable
from typing import Any, Literal

import numpy as np
import pandas as pd

# ----------------------------------------------------------------------
# Confidence levels

# The standard normal quantiles for two-sided confidence intervals at
# each level the handbook uses (chapter 7; ACS margins are at 90).
Z_SCORES = {
    90: 1.645,
    95: 1.960,
    99: 2.576,
}

# The confidence level of published ACS margins of error.
ACS_CONFIDENCE = 90


def _z_score(confidence: int) -> float:
    try:
        return Z_SCORES[confidence]
    except KeyError:
        raise ValueError(
            f'Unsupported confidence level {confidence!r}: '
            f'use one of {sorted(Z_SCORES)}') from None


def standard_error(moe: Any, confidence: int = ACS_CONFIDENCE) -> Any:
    """The standard error of an estimate from its margin of error
    (handbook chapter 8, formula 2).

    ACS 1-year estimates for 2005 and earlier used 1.65 rather than
    1.645; divide their margins by 1.65 instead.

    Args:
        moe: Margins of error: a number, NumPy array or pandas Series.
        confidence: The margins' confidence level: 90, 95 or 99.

    Returns:
        The standard errors, of the same type as `moe`.

    Raises:
        ValueError: `confidence` is not 90, 95 or 99.

    Example:
        ```python
        standard_error(5070)  # 3082.07
        ```
    """
    return moe / _z_score(confidence)


def rescale_moe(
        moe: Any,
        confidence: int,
        from_confidence: int = ACS_CONFIDENCE,
) -> Any:
    """Margins of error at another confidence level.

    Args:
        moe: Margins of error at `from_confidence`: a number, NumPy
            array or pandas Series.
        confidence: The level to convert to: 90, 95 or 99.
        from_confidence: The margins' level: 90 (that of ACS margins),
            95 or 99.

    Returns:
        The margins at `confidence`, of the same type as `moe`.

    Raises:
        ValueError: A confidence level is not 90, 95 or 99.

    Example:
        ```python
        rescale_moe(5070, 95)  # 6040.93
        ```
    """
    return standard_error(moe, from_confidence) * _z_score(confidence)


def coefficient_of_variation(
        estimate: Any,
        moe: Any,
        confidence: int = ACS_CONFIDENCE,
) -> Any:
    """The coefficient of variation of an estimate, in percent: its
    standard error relative to its value (handbook chapter 8, formula 4).
    Lower is more reliable.

    Args:
        estimate: Estimates: a number, NumPy array or pandas Series.
        moe: Their margins of error.
        confidence: The margins' confidence level: 90, 95 or 99.

    Returns:
        The coefficients of variation, in percent.

    Raises:
        ValueError: `confidence` is not 90, 95 or 99.

    Example:
        ```python
        coefficient_of_variation(203119, 5070)  # 1.52
        ```
    """
    return 100 * standard_error(moe, confidence) / estimate


# ----------------------------------------------------------------------
# Derived estimates


def moe_sum(
        moes: pd.DataFrame | pd.Series | Iterable[float],
        *,
        axis: Literal[0, 1] = 0,
        skipna: bool = False,
) -> Any:
    """The margin of error of a sum or difference of estimates: the
    square root of the sum of the squared margins (handbook chapter 8,
    formula 1).

    Use it to combine geographies (e.g. counties into a region) or
    categories (e.g. income brackets into a wider one).

    Args:
        moes: The margins of error of the estimates combined: a pandas
            Series or any iterable of numbers, or a DataFrame to
            combine along `axis`.
        axis: For a DataFrame, 0 to combine the rows of each column
            and 1 to combine the columns of each row.
        skipna: Leave out missing margins.  By default a missing margin
            makes the result missing, since the sum's margin is then
            unknown.  The result is missing when every margin is.

    Returns:
        The margin of error of the sum: a number, or a Series for a
        DataFrame.

    Example:
        Three income brackets combined, for each row of `df`:

        ```python
        moe_sum(df[['B19001_005M', 'B19001_006M', 'B19001_007M']], axis=1)
        ```
    """
    if not isinstance(moes, pd.DataFrame | pd.Series):
        moes = pd.Series(list(moes), dtype=float)
    squares = moes.astype(float).pow(2)
    if isinstance(squares, pd.DataFrame):
        return squares.sum(axis=axis, skipna=skipna, min_count=1) ** 0.5
    return squares.sum(skipna=skipna, min_count=1) ** 0.5


def moe_proportion(
        numerator: Any,
        denominator: Any,
        *,
        numerator_moe: Any,
        denominator_moe: Any,
) -> Any:
    """The margin of error of a proportion, an estimate divided by
    another that includes it, such as never-married women divided by
    all women (handbook chapter 8, formula 6).

    Where the formula would take the square root of a negative number,
    it uses the ratio formula (`moe_ratio`) instead, as the handbook
    directs.

    Args:
        numerator: Estimates of the part: a number, NumPy array or
            pandas Series.
        denominator: Estimates of the whole.
        numerator_moe: The margins of error of `numerator`.
        denominator_moe: The margins of error of `denominator`.

    Returns:
        The margins of error of the proportions.  Multiply them by 100
        for percentages.

    Example:
        ```python
        moe_proportion(203119, 630498, numerator_moe=5070,
                       denominator_moe=831)  # 0.0080
        ```
    """
    proportion = numerator / denominator
    denominator_term = proportion ** 2 * denominator_moe ** 2
    radicand = numerator_moe ** 2 - denominator_term
    # Adding the term back twice turns the minus into the ratio
    # formula's plus where the difference is negative; the comparison
    # works the same for numbers, arrays and Series, and NaN stays NaN.
    radicand = radicand + (radicand < 0) * 2 * denominator_term
    return radicand ** 0.5 / denominator


def moe_ratio(
        numerator: Any,
        denominator: Any,
        *,
        numerator_moe: Any,
        denominator_moe: Any,
) -> Any:
    """The margin of error of a ratio of estimates where the numerator
    is not part of the denominator, such as never-married men to
    never-married women (handbook chapter 8, formula 7).

    Args:
        numerator: Estimates of the numerator: a number, NumPy array or
            pandas Series.
        denominator: Estimates of the denominator.
        numerator_moe: The margins of error of `numerator`.
        denominator_moe: The margins of error of `denominator`.

    Returns:
        The margins of error of the ratios.

    Example:
        ```python
        moe_ratio(226840, 203119, numerator_moe=5557,
                  denominator_moe=5070)  # 0.039
        ```
    """
    ratio = numerator / denominator
    radicand = numerator_moe ** 2 + ratio ** 2 * denominator_moe ** 2
    return radicand ** 0.5 / denominator


def moe_percent_change(
        current: Any,
        earlier: Any,
        *,
        current_moe: Any,
        earlier_moe: Any,
) -> Any:
    """The margin of error of the percent change from an earlier
    estimate to a current one, in percentage points (handbook chapter 8,
    formula 8).

    It ignores the correlation between estimates of overlapping periods
    (e.g. the 2014-2018 and 2016-2020 ACS 5-year estimates).  To test
    whether such estimates differ, use `significant_difference` with
    `overlap` instead.

    Args:
        current: The current estimates: a number, NumPy array or pandas
            Series.
        earlier: The earlier estimates.
        current_moe: The margins of error of `current`.
        earlier_moe: The margins of error of `earlier`.

    Returns:
        The margins of error of `100 * (current - earlier) / earlier`.

    Example:
        ```python
        moe_percent_change(226840, 203119, current_moe=5557,
                           earlier_moe=5070)  # 3.9
        ```
    """
    return 100 * moe_ratio(current, earlier, numerator_moe=current_moe,
                           denominator_moe=earlier_moe)


def moe_product(
        first: Any,
        second: Any,
        *,
        first_moe: Any,
        second_moe: Any,
) -> Any:
    """The margin of error of the product of two estimates, such as a
    count times a proportion (handbook chapter 8, formula 9).

    Args:
        first: The first estimates: a number, NumPy array or pandas
            Series.
        second: The second estimates.  Give percentages as proportions
            (e.g. 0.824 for 82.4 percent), with their margins likewise.
        first_moe: The margins of error of `first`.
        second_moe: The margins of error of `second`.

    Returns:
        The margins of error of the products.

    Example:
        ```python
        moe_product(74506512, 0.824, first_moe=228238,
                    second_moe=0.001)  # 202289
        ```
    """
    radicand = first ** 2 * second_moe ** 2 + second ** 2 * first_moe ** 2
    return radicand ** 0.5


# ----------------------------------------------------------------------
# Replicate estimates


def replicate_moe(
        estimate: Any,
        replicates: Any,
        *,
        confidence: int = ACS_CONFIDENCE,
) -> Any:
    """The margin of error of an estimate computed from microdata or
    from the ACS Variance Replicate Tables, by the successive difference
    replicate method the Census Bureau uses for its own tables (chapter
    5 of the
    [PUMS handbook](https://www.census.gov/content/dam/Census/library/publications/2021/acs/acs_pums_handbook_2021.pdf)).

    Compute the estimate with the main weight (e.g. `PWGTP`), then again
    with each of the 80 replicate weights (`PWGTP1` to `PWGTP80`).  The
    same formula serves counts, aggregates, percentages, ratios, medians
    and others.  `TabulationQueryBuilder.with_moe` does all of this for
    counts and averages.

    If every replicate equals the estimate, the margin is 0.  That is
    right for estimates controlled to independent ones, but not for an
    estimate of 0, or a percentage of 0 or 100, whose replicates cannot
    differ.

    Args:
        estimate: The estimates: a number, NumPy array or pandas Series.
        replicates: The replicate estimates: for one estimate, a
            collection of them; for a Series, a DataFrame with the same
            index and a column for each replicate; for an array, an
            array with the replicates along one more, last, axis.
        confidence: The margins' confidence level: 90, 95 or 99.

    Returns:
        The margins of error, of the same type as `estimate`.

    Raises:
        ValueError: The shapes or indexes do not match, there are no
            replicates, or `confidence` is not 90, 95 or 99.

    Example:
        ```python
        weights = [f'PWGTP{i}' for i in range(1, 81)]
        men = records[records.SEX == '1']
        replicate_moe(men.PWGTP.sum(), men[weights].sum())
        ```
    """
    if (isinstance(estimate, pd.Series) and isinstance(replicates, pd.DataFrame)
            and not estimate.index.equals(replicates.index)):
        raise ValueError('The estimates and replicates have different indexes')
    values = np.asarray(estimate, dtype=float)
    repeated = np.asarray(replicates, dtype=float)
    if repeated.shape[:-1] != values.shape or not repeated.size:
        raise ValueError(
            f'Expected replicates along the last axis for estimates of shape '
            f'{values.shape}, not shape {repeated.shape}')
    # 4 is the method's constant; the ACS has 80 replicates.
    variance = 4 * ((repeated - values[..., None]) ** 2).mean(axis=-1)
    return _like(np.asarray(variance ** 0.5 * _z_score(confidence)), estimate)


# ----------------------------------------------------------------------
# Confidence intervals and comparisons


def confidence_interval(
        estimate: Any,
        moe: Any,
        *,
        lower: float | None = None,
        upper: float | None = None,
) -> tuple[Any, Any]:
    """The confidence interval of an estimate: the estimate plus and
    minus its margin of error, at the margin's confidence level
    (handbook chapter 7).

    Use `lower` and `upper` for natural limits, such as 0 for a count
    and 100 for a percentage.  Convert the margins with `rescale_moe`
    first for an interval at another confidence level.

    Args:
        estimate: Estimates: a number, NumPy array or pandas Series.
        moe: Their margins of error.
        lower: The smallest value an estimate can take, if any.
        upper: The largest value an estimate can take, if any.

    Returns:
        The lower and upper bounds of the intervals.

    Example:
        ```python
        confidence_interval(564757, 10127)  # (554630, 574884)
        confidence_interval(1200, 1500, lower=0)  # (0, 2700)
        ```
    """
    low = estimate - moe
    high = estimate + moe
    if lower is not None:
        low = np.maximum(low, lower)
    if upper is not None:
        high = np.minimum(high, upper)
    return low, high


def period_overlap(vintage1: int, vintage2: int, years: int) -> float:
    """The fraction of years that two ACS periods of the same length
    share, for comparing overlapping multiyear estimates (handbook
    chapter 7, formula 4).

    A query result's vintage is in `df.attrs['vintage']`, and its
    dataset (e.g. `'acs/acs5'`) in `df.attrs['dataset']`.  After
    `uscensus.geo.harmonize` or `uscensus.geo.apply_crosswalk`,
    `attrs['vintage']` is the year of the geographies, and the data's
    own year is in `attrs['source_vintage']`: use that one here, since
    two results harmonized to the same geographies would otherwise
    appear to be the same period.

    Args:
        vintage1: The last year of one period (e.g. 2014 for the
            2010-2014 ACS 5-year estimates).
        vintage2: The last year of the other period.
        years: The length of each period in years: 5 for 5-year
            estimates, 1 for 1-year estimates.

    Returns:
        The number of shared years divided by `years`: 0 when the
        periods do not overlap.

    Raises:
        ValueError: `years` is less than 1.

    Example:
        ```python
        period_overlap(2010, 2014, 5)  # 2006-2010 and 2010-2014: 0.2
        ```
    """
    if years < 1:
        raise ValueError(f'A period must be at least 1 year long: {years!r}')
    return max(0, years - abs(vintage1 - vintage2)) / years


def difference_z_score(
        estimate1: Any,
        estimate2: Any,
        *,
        moe1: Any,
        moe2: Any,
        overlap: float = 0.0,
        moe_confidence: int = ACS_CONFIDENCE,
) -> Any:
    """The test statistic for the difference between two estimates: the
    difference divided by its standard error (handbook chapter 7,
    formulas 3 and 4).

    The estimates must not overlap: two different counties or age
    groups, not a state and a county in it.

    Args:
        estimate1: The first estimates: a number, NumPy array or pandas
            Series.
        estimate2: The estimates to compare them with.
        moe1: The margins of error of `estimate1`.
        moe2: The margins of error of `estimate2`.
        overlap: For estimates of overlapping multiyear periods, the
            fraction of years they share (see `period_overlap`).
        moe_confidence: The margins' confidence level: 90, 95 or 99.

    Returns:
        The test statistics, `estimate1 - estimate2` divided by the
        standard error of the difference.  The difference is
        significant where the absolute value exceeds the critical value
        in `Z_SCORES` (see `significant_difference`).

    Raises:
        ValueError: `overlap` is not at least 0 and less than 1, or
            `moe_confidence` is not 90, 95 or 99.

    Example:
        ```python
        difference_z_score(12.6, 10.5, moe1=0.2, moe2=0.3)  # 9.581
        ```
    """
    if not 0 <= overlap < 1:
        raise ValueError(
            f'overlap must be at least 0 and less than 1: {overlap!r}')
    variance = (standard_error(moe1, moe_confidence) ** 2
                + standard_error(moe2, moe_confidence) ** 2)
    return (estimate1 - estimate2) / ((1 - overlap) * variance) ** 0.5


# The corrections for multiple comparisons `significant_difference`
# accepts: Bonferroni and Holm control the chance of any false positive
# among the comparisons; Benjamini-Hochberg ('fdr_bh', statsmodels'
# name) controls the expected share of false positives among those
# found, which suits many comparisons (e.g. every tract in a county).
CORRECTIONS = ('bonferroni', 'holm', 'fdr_bh')

# erfc for arrays: NumPy has none, and SciPy is not a dependency.
_erfc = np.vectorize(math.erfc, otypes=[float])


def _like(values: np.ndarray, template: Any) -> Any:
    """`values` shaped like `template`: a Series with its index, an
    array, or a scalar.
    """
    if isinstance(template, pd.Series):
        return pd.Series(values, index=template.index, name=template.name)
    if np.ndim(template) == 0:
        return values.item()
    return values


def difference_p_value(
        estimate1: Any,
        estimate2: Any,
        *,
        moe1: Any,
        moe2: Any,
        overlap: float = 0.0,
        moe_confidence: int = ACS_CONFIDENCE,
) -> Any:
    """The two-sided p-value of the difference between two estimates:
    the probability of a difference at least this large if the
    estimates' true values were equal (handbook chapter 7, formulas 3
    and 4).

    Use it with a correction for multiple comparisons other than those
    `significant_difference` offers, e.g. with statsmodels'
    `multipletests`.

    Args:
        estimate1: The first estimates: a number, NumPy array or pandas
            Series.
        estimate2: The estimates to compare them with.
        moe1: The margins of error of `estimate1`.
        moe2: The margins of error of `estimate2`.
        overlap: For estimates of overlapping multiyear periods, the
            fraction of years they share (see `period_overlap`).
        moe_confidence: The margins' confidence level: 90, 95 or 99.

    Returns:
        The p-values, NaN where an estimate or margin is missing.

    Raises:
        ValueError: `overlap` is not at least 0 and less than 1, or
            `moe_confidence` is not 90, 95 or 99.

    Example:
        ```python
        difference_p_value(10.8, 10.5, moe1=0.2, moe2=0.3)  # 0.171
        ```
    """
    z = difference_z_score(estimate1, estimate2, moe1=moe1, moe2=moe2,
                           overlap=overlap, moe_confidence=moe_confidence)
    return _like(_erfc(np.abs(np.asarray(z, dtype=float)) / math.sqrt(2)), z)


def _reject(p_values: np.ndarray, alpha: float, method: str) -> np.ndarray:
    """Which of `p_values` are significant at `alpha` after `method`'s
    correction for the number of comparisons, the p-values that are not
    NaN.  Missing p-values are never significant.
    """
    found = ~np.isnan(p_values)
    count = int(found.sum())
    reject = np.zeros(p_values.shape, dtype=bool)
    if not count:
        return reject
    order = np.argsort(np.where(found, p_values, np.inf))[:count]
    ranked = p_values[order]
    rank = np.arange(1, count + 1)
    if method == 'bonferroni':
        passed = ranked <= alpha / count
    elif method == 'holm':
        # Step down from the smallest p-value; stop at the first that
        # fails its threshold.
        passed = np.logical_and.accumulate(ranked <= alpha / (count - rank + 1))
    else:
        # Step up: everything up to the largest p-value under its
        # threshold.
        under = np.nonzero(ranked <= alpha * rank / count)[0]
        passed = rank <= (under[-1] + 1 if under.size else 0)
    reject[order] = passed
    return reject


def significant_difference(
        estimate1: Any,
        estimate2: Any,
        *,
        moe1: Any,
        moe2: Any,
        confidence: int = ACS_CONFIDENCE,
        overlap: float = 0.0,
        moe_confidence: int = ACS_CONFIDENCE,
        method: str | None = None,
) -> Any:
    """Whether two estimates differ significantly (handbook chapter 7,
    formulas 3 and 4).

    The estimates must not overlap: two different counties or age
    groups, not a state and a county in it.  A missing estimate or
    margin gives False; `difference_z_score` gives NaN for it.

    Each test at 90 percent confidence has a 10 percent chance of a
    false positive, so among several comparisons the chance of at least
    one grows (to 1 - 0.9**k for k comparisons).  When the conclusion
    rests on the comparisons together (e.g. "Arlington differs from
    each of its neighbors"), pass a `method` to correct for their
    number: the comparisons are then the elements of the arrays or
    Series given, other than those with a missing value.  The handbook
    applies no correction, nor does the Census Bureau's Statistical
    Testing Tool.

    Args:
        estimate1: The first estimates: a number, NumPy array or pandas
            Series.
        estimate2: The estimates to compare them with.
        moe1: The margins of error of `estimate1`.
        moe2: The margins of error of `estimate2`.
        confidence: The test's confidence level: 90, 95 or 99.
        overlap: For estimates of overlapping multiyear periods, the
            fraction of years they share (see `period_overlap`).
        moe_confidence: The margins' confidence level: 90, 95 or 99.
        method: A correction for multiple comparisons: `'holm'`
            (Holm's step-down procedure, which finds at least as many
            differences as Bonferroni with the same guarantee),
            `'bonferroni'`, or `'fdr_bh'` (Benjamini-Hochberg, for many
            comparisons).  None, the default, tests each comparison on
            its own.  For other corrections, pass the p-values from
            `difference_p_value` to statsmodels' `multipletests`; for
            comparisons with one reference, Dunnett's procedure is
            slightly more powerful than Holm's.

    Returns:
        True where the difference is significant at `confidence`.

    Raises:
        ValueError: `overlap` is not at least 0 and less than 1, a
            confidence level is not 90, 95 or 99, or `method` is not
            one of `CORRECTIONS`.

    Example:
        ```python
        significant_difference(12.6, 10.5, moe1=0.2, moe2=0.3)  # True
        significant_difference(10.8, 10.5, moe1=0.2, moe2=0.3)  # False
        ```

        Other counties' median household income against one county's,
        corrected for the number of comparisons:

        ```python
        others = df[df.county != '013']
        reference = df[df.county == '013'].iloc[0]
        significant_difference(others.B19013_001E, reference.B19013_001E,
                               moe1=others.B19013_001M,
                               moe2=reference.B19013_001M, method='holm')
        ```
    """
    critical = _z_score(confidence)
    if method is None:
        z = difference_z_score(estimate1, estimate2, moe1=moe1, moe2=moe2,
                               overlap=overlap, moe_confidence=moe_confidence)
        return abs(z) > critical
    if method not in CORRECTIONS:
        raise ValueError(f'Unknown correction {method!r}: use one of '
                         f'{CORRECTIONS}')
    p_values = difference_p_value(estimate1, estimate2, moe1=moe1, moe2=moe2,
                                  overlap=overlap,
                                  moe_confidence=moe_confidence)
    alpha = 1 - confidence / 100
    flat = np.atleast_1d(np.asarray(p_values, dtype=float))
    return _like(_reject(flat, alpha, method).reshape(np.shape(p_values)),
                 p_values)
