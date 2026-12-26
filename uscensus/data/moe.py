"""Margins of error for estimates derived from ACS estimates, by the
approximations in chapter 8 of the Census Bureau's ACS handbook,
[Calculating Measures of Error for Derived Estimates](https://www.census.gov/content/dam/Census/library/publications/2020/acs/acs_general_handbook_2020_ch08.pdf).

ACS margins of error (fields ending in M, e.g. B19013_001M for
B19013_001E) are published at the 90 percent confidence level.  The
functions here take and return margins at that level; use
`rescale_moe` for another one.  Each works element by element on
numbers, NumPy arrays or pandas Series, except `moe_sum`, which
combines a collection of margins.

The approximations ignore the covariance between the estimates
combined, so a derived margin can be larger or smaller than one
computed directly, and the difference grows with the number of
estimates.  Prefer a published table that already has the combination
(e.g. a collapsed table or a data profile) when there is one.

A margin of error of -555555555 (annotation "*****") marks an estimate
controlled to an independent estimate, whose margin may be treated as
zero.  `QueryBuilder` replaces it with NaN by default, like the other
special values, which makes any sum including it NaN; pass
`controlled_moe_as_zero=True` to get 0 instead:

```python
df = (QueryBuilder(acs, controlled_moe_as_zero=True)
      .set_fields('B01003_001E', 'B01003_001M')
      .set_geo_for('county', '*')
      .add_geo_in('state', '51')
      .query())
```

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
                               never_married_moe, women_moe)
    ```

    To combine geographies by group, aggregate the margins with
    `moe_sum`:

    ```python
    df.groupby('REGION').agg(estimate=('B01003_001E', 'sum'),
                             moe=('B01003_001M', moe_sum))
    ```
"""
from collections.abc import Iterable
from typing import Any, Literal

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
    (handbook formula 2).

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
    standard error relative to its value (handbook formula 4).  Lower is
    more reliable.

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
    square root of the sum of the squared margins (handbook formula 1).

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
        numerator_moe: Any,
        denominator_moe: Any,
) -> Any:
    """The margin of error of a proportion, an estimate divided by
    another that includes it, such as never-married women divided by
    all women (handbook formula 6).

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
        moe_proportion(203119, 630498, 5070, 831)  # 0.0080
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
        numerator_moe: Any,
        denominator_moe: Any,
) -> Any:
    """The margin of error of a ratio of estimates where the numerator
    is not part of the denominator, such as never-married men to
    never-married women (handbook formula 7).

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
        moe_ratio(226840, 203119, 5557, 5070)  # 0.039
        ```
    """
    ratio = numerator / denominator
    radicand = numerator_moe ** 2 + ratio ** 2 * denominator_moe ** 2
    return radicand ** 0.5 / denominator


def moe_percent_change(
        current: Any,
        earlier: Any,
        current_moe: Any,
        earlier_moe: Any,
) -> Any:
    """The margin of error of the percent change from an earlier
    estimate to a current one, in percentage points (handbook
    formula 8).

    It ignores the correlation between estimates of overlapping periods
    (e.g. the 2014-2018 and 2016-2020 ACS 5-year estimates).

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
        moe_percent_change(226840, 203119, 5557, 5070)  # 3.9
        ```
    """
    return 100 * moe_ratio(current, earlier, current_moe, earlier_moe)


def moe_product(
        first: Any,
        second: Any,
        first_moe: Any,
        second_moe: Any,
) -> Any:
    """The margin of error of the product of two estimates, such as a
    count times a proportion (handbook formula 9).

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
        moe_product(74506512, 0.824, 228238, 0.001)  # 202289
        ```
    """
    radicand = first ** 2 * second_moe ** 2 + second ** 2 * first_moe ** 2
    return radicand ** 0.5
