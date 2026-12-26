"""The margin of error formulas, checked against the worked examples in
chapter 8 of the ACS handbook (2020)."""
import math

import numpy as np
import pandas as pd
import pytest

from uscensus.data import (
    coefficient_of_variation,
    moe_percent_change,
    moe_product,
    moe_proportion,
    moe_ratio,
    moe_sum,
    rescale_moe,
    standard_error,
)

# Table 8.1: never-married women in Fairfax County, Arlington County and
# Alexandria City, Virginia (2015 ACS 1-year, B12001).
NEVER_MARRIED_WOMEN = pd.DataFrame({
    'estimate': [135173, 43104, 24842],
    'moe': [3860, 2642, 1957],
})
# Table 8.4: all women aged 15 and older in the same places.
ALL_WOMEN_MOE = [391, 572, 459]
ALL_WOMEN = 466037 + 97360 + 67101
# Table 8.5: never-married men in the same places.
NEVER_MARRIED_MEN_MOE = [4222, 2819, 2259]
NEVER_MARRIED_MEN = 156720 + 44613 + 25507


# ----------------------------------------------------------------------
# Sums


def test_moe_sum_of_geographies() -> None:
    """Example 1: three jurisdictions combined."""
    assert round(moe_sum(NEVER_MARRIED_WOMEN['moe'])) == 5070
    assert round(moe_sum(ALL_WOMEN_MOE)) == 831


def test_moe_sum_of_categories() -> None:
    """Example 2: Loudoun County income brackets combined (B19001)."""
    assert round(moe_sum([743, 722])) == 1036
    assert round(moe_sum([685, 631])) == 931
    assert round(moe_sum([1007, 647, 996])) == 1557


def test_moe_sum_of_dataframe() -> None:
    df = pd.DataFrame({'a': [3, 6], 'b': [4, 8]})
    assert moe_sum(df, axis=1).tolist() == [5, 10]
    assert moe_sum(df).tolist() == pytest.approx([45 ** 0.5, 80 ** 0.5])


def test_moe_sum_of_groups() -> None:
    df = pd.DataFrame({'region': ['a', 'a', 'b'], 'moe': [3, 4, 12]})
    result = df.groupby('region')['moe'].agg(moe_sum)
    assert result.to_dict() == {'a': 5, 'b': 12}


def test_moe_sum_missing() -> None:
    assert math.isnan(moe_sum([3, np.nan, 4]))
    assert moe_sum([3, np.nan, 4], skipna=True) == 5
    assert math.isnan(moe_sum([np.nan], skipna=True))
    df = pd.DataFrame({'a': [3, np.nan], 'b': [4, np.nan]})
    result = moe_sum(df, axis=1, skipna=True)
    assert result[0] == 5
    assert math.isnan(result[1])


# ----------------------------------------------------------------------
# Standard errors, coefficients of variation and confidence levels


def test_standard_error_and_coefficient_of_variation() -> None:
    """Example 2's subgroups (Table 8.2's method)."""
    assert round(standard_error(1036)) == 630
    assert round(standard_error(931)) == 566
    assert round(standard_error(1557)) == 947
    assert round(coefficient_of_variation(3497, 1036), 1) == 18.0
    assert round(coefficient_of_variation(3537, 931), 1) == 16.0
    assert round(coefficient_of_variation(7270, 1557), 1) == 13.0


def test_standard_error_of_series() -> None:
    result = standard_error(pd.Series([1645, 3290], index=['x', 'y']))
    assert result.to_dict() == pytest.approx({'x': 1000, 'y': 2000})


def test_rescale_moe() -> None:
    assert rescale_moe(1645, 95) == pytest.approx(1960)
    assert rescale_moe(1645, 99) == pytest.approx(2576)
    assert rescale_moe(2576, 90, from_confidence=99) == pytest.approx(1645)
    assert standard_error(1960, confidence=95) == pytest.approx(1000)


@pytest.mark.parametrize('confidence', [80, 0.9])
def test_unsupported_confidence(confidence: float) -> None:
    with pytest.raises(ValueError, match='Unsupported confidence level'):
        standard_error(1000, confidence)  # type: ignore[arg-type]


# ----------------------------------------------------------------------
# Proportions, ratios, percent change and products


def test_moe_proportion() -> None:
    """Example 3: the share of women who have never married."""
    never_married_moe = moe_sum(NEVER_MARRIED_WOMEN['moe'])
    all_women_moe = moe_sum(ALL_WOMEN_MOE)
    never_married = NEVER_MARRIED_WOMEN['estimate'].sum()
    assert round(never_married / ALL_WOMEN, 3) == 0.322
    moe = moe_proportion(never_married, ALL_WOMEN,
                         never_married_moe, all_women_moe)
    assert round(100 * moe, 1) == 0.8
    assert round(standard_error(100 * moe), 3) == 0.488


def test_moe_proportion_falls_back_to_ratio() -> None:
    """A negative radicand switches to the ratio formula."""
    assert moe_proportion(50, 100, 1, 10) == moe_ratio(50, 100, 1, 10)
    numerators = pd.Series([50, 50])
    numerator_moes = pd.Series([1, 10])
    result = moe_proportion(numerators, 100, numerator_moes, 10)
    assert result[0] == moe_ratio(50, 100, 1, 10)
    assert result[1] == pytest.approx((100 - 25) ** 0.5 / 100)


def test_moe_proportion_missing() -> None:
    result = moe_proportion(np.array([50.0, np.nan]), 100, 10, 1)
    assert not math.isnan(result[0])
    assert math.isnan(result[1])


def test_moe_ratio() -> None:
    """Example 4: never-married men per never-married woman."""
    men_moe = moe_sum(NEVER_MARRIED_MEN_MOE)
    women_moe = moe_sum(NEVER_MARRIED_WOMEN['moe'])
    women = NEVER_MARRIED_WOMEN['estimate'].sum()
    assert round(NEVER_MARRIED_MEN / women, 3) == 1.117
    moe = moe_ratio(NEVER_MARRIED_MEN, women, men_moe, women_moe)
    assert round(moe, 3) == 0.039
    assert round(standard_error(moe), 3) == 0.024
    ratio = NEVER_MARRIED_MEN / women
    assert round(coefficient_of_variation(ratio, moe), 1) == 2.1


def test_moe_percent_change() -> None:
    """Formula 8 is 100 times the ratio's margin of error."""
    result = moe_percent_change(226840, 203119, 5557, 5070)
    assert result == pytest.approx(100 * moe_ratio(226840, 203119, 5557, 5070))


def test_moe_product() -> None:
    """Owner-occupied 1-unit detached housing units in 2015 (S2504)."""
    moe = moe_product(74506512, 0.824, 228238, 0.001)
    assert round(moe) == 202289
    assert round(standard_error(moe)) == 122972
    assert round(coefficient_of_variation(74506512 * 0.824, moe), 1) == 0.2


def test_elementwise_on_series() -> None:
    numerators = pd.Series([226840, 113420], index=['x', 'y'])
    result = moe_ratio(numerators, 203119, pd.Series([5556, 2778],
                                                     index=['x', 'y']), 5070)
    assert list(result.index) == ['x', 'y']
    assert round(result['x'], 3) == 0.039
