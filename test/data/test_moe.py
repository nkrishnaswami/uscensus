"""The margin of error formulas, checked against the worked examples in
chapters 7 (2018) and 8 (2020) of the ACS handbook."""
import math

import numpy as np
import pandas as pd
import pytest

from uscensus.data import (
    coefficient_of_variation,
    confidence_interval,
    difference_p_value,
    difference_z_score,
    moe_percent_change,
    moe_product,
    moe_proportion,
    moe_ratio,
    moe_sum,
    period_overlap,
    replicate_moe,
    rescale_moe,
    significant_difference,
    standard_error,
)
from uscensus.data.moe import _reject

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
# Arguments


@pytest.mark.parametrize('function', [
    moe_proportion, moe_ratio, moe_percent_change, moe_product,
    difference_z_score, difference_p_value, significant_difference])
def test_margins_only_by_keyword(function) -> None:
    # An estimate followed by its own margin, as for a single estimate.
    with pytest.raises(TypeError, match='positional argument'):
        function(12.6, 0.2, 10.5, 0.3)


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
                         numerator_moe=never_married_moe,
                         denominator_moe=all_women_moe)
    assert round(100 * moe, 1) == 0.8
    assert round(standard_error(100 * moe), 3) == 0.488


def test_moe_proportion_falls_back_to_ratio() -> None:
    """A negative radicand switches to the ratio formula."""
    assert moe_proportion(50, 100, numerator_moe=1, denominator_moe=10) == (
        moe_ratio(50, 100, numerator_moe=1, denominator_moe=10))
    numerators = pd.Series([50, 50])
    numerator_moes = pd.Series([1, 10])
    result = moe_proportion(numerators, 100, numerator_moe=numerator_moes,
                            denominator_moe=10)
    assert result[0] == moe_ratio(50, 100, numerator_moe=1, denominator_moe=10)
    assert result[1] == pytest.approx((100 - 25) ** 0.5 / 100)


def test_moe_proportion_missing() -> None:
    result = moe_proportion(np.array([50.0, np.nan]), 100, numerator_moe=10,
                            denominator_moe=1)
    assert not math.isnan(result[0])
    assert math.isnan(result[1])


def test_moe_ratio() -> None:
    """Example 4: never-married men per never-married woman."""
    men_moe = moe_sum(NEVER_MARRIED_MEN_MOE)
    women_moe = moe_sum(NEVER_MARRIED_WOMEN['moe'])
    women = NEVER_MARRIED_WOMEN['estimate'].sum()
    assert round(NEVER_MARRIED_MEN / women, 3) == 1.117
    moe = moe_ratio(NEVER_MARRIED_MEN, women, numerator_moe=men_moe,
                    denominator_moe=women_moe)
    assert round(moe, 3) == 0.039
    assert round(standard_error(moe), 3) == 0.024
    ratio = NEVER_MARRIED_MEN / women
    assert round(coefficient_of_variation(ratio, moe), 1) == 2.1


def test_moe_percent_change() -> None:
    """Formula 8 is 100 times the ratio's margin of error."""
    result = moe_percent_change(226840, 203119, current_moe=5557,
                                earlier_moe=5070)
    assert result == pytest.approx(100 * moe_ratio(
        226840, 203119, numerator_moe=5557, denominator_moe=5070))


def test_moe_product() -> None:
    """Owner-occupied 1-unit detached housing units in 2015 (S2504)."""
    moe = moe_product(74506512, 0.824, first_moe=228238, second_moe=0.001)
    assert round(moe) == 202289
    assert round(standard_error(moe)) == 122972
    assert round(coefficient_of_variation(74506512 * 0.824, moe), 1) == 0.2


def test_elementwise_on_series() -> None:
    numerators = pd.Series([226840, 113420], index=['x', 'y'])
    result = moe_ratio(numerators, 203119,
                       numerator_moe=pd.Series([5556, 2778], index=['x', 'y']),
                       denominator_moe=5070)
    assert list(result.index) == ['x', 'y']
    assert round(result['x'], 3) == 0.039


# ----------------------------------------------------------------------
# Chapter 7: confidence intervals and comparisons


def test_confidence_interval() -> None:
    """One-person households in Colorado (2015 ACS 1-year, DP02)."""
    assert confidence_interval(564757, 10127) == (554630, 574884)
    assert round(standard_error(10127), 3) == 6156.231
    assert round(coefficient_of_variation(564757, 10127), 1) == 1.1


def test_confidence_interval_limits() -> None:
    low, high = confidence_interval(pd.Series([1200, 99.0]), pd.Series([1500, 2.0]),
                                    lower=0, upper=100)
    assert low.tolist() == [0, 97]
    assert high.tolist() == [100, 100]
    low, high = confidence_interval(1200, 1500, lower=0)
    assert (low, high) == (0, 2700)


def test_significant_difference() -> None:
    """Householders aged 65 or older living alone (2015 ACS)."""
    # Florida and Arizona.
    z = difference_z_score(12.6, 10.5, moe1=0.2, moe2=0.3)
    assert round(z, 3) == 9.581
    assert significant_difference(12.6, 10.5, moe1=0.2, moe2=0.3)
    # Indiana and Arizona.
    z = difference_z_score(10.8, 10.5, moe1=0.2, moe2=0.3)
    assert round(z, 3) == 1.369
    assert not significant_difference(10.8, 10.5, moe1=0.2, moe2=0.3)


def test_significant_difference_overlapping_periods() -> None:
    """Holmes County, Florida: 2010-2014 and 2006-2010 share 1 year."""
    overlap = period_overlap(2014, 2010, 5)
    assert overlap == 0.2
    z = difference_z_score(13.1, 13.6, moe1=2.3, moe2=2.3, overlap=overlap)
    assert round(abs(z), 3) == 0.283
    assert z < 0
    assert not significant_difference(13.1, 13.6, moe1=2.3, moe2=2.3,
                                      overlap=overlap)


def test_significant_difference_confidence() -> None:
    # z = 2.0: significant at 90 and 95 percent, not at 99.
    se = 1 / 2 ** 0.5
    moe = se * 1.645
    assert difference_z_score(2, 0, moe1=moe, moe2=moe) == pytest.approx(2)
    assert significant_difference(2, 0, moe1=moe, moe2=moe, confidence=95)
    assert not significant_difference(2, 0, moe1=moe, moe2=moe, confidence=99)
    moe_99 = rescale_moe(moe, 99)
    assert difference_z_score(2, 0, moe1=moe_99, moe2=moe_99,
                              moe_confidence=99) == pytest.approx(2)


def test_significant_difference_series() -> None:
    result = significant_difference(pd.Series([12.6, 10.8, np.nan]), 10.5,
                                    moe1=pd.Series([0.2, 0.2, 0.2]), moe2=0.3)
    assert result.tolist() == [True, False, False]


@pytest.mark.parametrize('overlap', [-0.1, 1.0])
def test_invalid_overlap(overlap: float) -> None:
    with pytest.raises(ValueError, match='overlap must be'):
        difference_z_score(1, 2, moe1=1, moe2=1, overlap=overlap)


def test_period_overlap() -> None:
    assert period_overlap(2013, 2014, 5) == 0.8
    assert period_overlap(2010, 2015, 5) == 0
    assert period_overlap(2020, 2010, 5) == 0
    assert period_overlap(2021, 2021, 1) == 1
    assert period_overlap(2020, 2021, 1) == 0
    with pytest.raises(ValueError, match='at least 1 year'):
        period_overlap(2020, 2021, 0)


# ----------------------------------------------------------------------
# p-values and multiple comparisons


def test_difference_p_value() -> None:
    # Indiana and Arizona: z = 1.369.
    p = difference_p_value(10.8, 10.5, moe1=0.2, moe2=0.3)
    assert round(p, 3) == 0.171
    # The critical value at 90 percent gives p = 0.10.
    moe = 1.645 / 2 ** 0.5
    assert difference_p_value(1.645, 0, moe1=moe, moe2=moe) == pytest.approx(
        0.1, abs=1e-4)
    assert difference_p_value(1, 1, moe1=1, moe2=1) == 1


def test_difference_p_value_shapes() -> None:
    series = difference_p_value(pd.Series([1.0, np.nan], index=['a', 'b']),
                                0, moe1=1, moe2=1)
    assert list(series.index) == ['a', 'b']
    assert math.isnan(series['b'])
    array = difference_p_value(np.array([0.0, 2.0]), 0, moe1=1, moe2=1)
    assert isinstance(array, np.ndarray)
    assert array[0] == 1


# The notebook's comparisons with Arlington of the share of women who
# have never married (2017-2021): Fairfax (z = -20.98) and Alexandria
# (z = -1.68, p = 0.093).
SHARES = pd.Series([0.289571, 0.402068], index=['Fairfax', 'Alexandria'])
SHARE_MOES = pd.Series([0.003832, 0.014862], index=SHARES.index)
ARLINGTON, ARLINGTON_MOE = 0.420067, 0.009486


@pytest.mark.parametrize(('method', 'expected'), [
    (None, [True, True]),
    ('bonferroni', [True, False]),
    ('holm', [True, True]),
    ('fdr_bh', [True, True]),
])
def test_significant_difference_corrections(method, expected) -> None:
    result = significant_difference(SHARES, ARLINGTON, moe1=SHARE_MOES,
                                    moe2=ARLINGTON_MOE, method=method)
    assert list(result.index) == list(SHARES.index)
    assert result.tolist() == expected


def test_significant_difference_correction_scalar() -> None:
    # One comparison: every correction is the test itself.
    for method in ('bonferroni', 'holm', 'fdr_bh'):
        assert significant_difference(12.6, 10.5, moe1=0.2, moe2=0.3,
                                      method=method) is True
        assert significant_difference(10.8, 10.5, moe1=0.2, moe2=0.3,
                                      method=method) is False


def test_significant_difference_correction_missing() -> None:
    # A missing comparison is not significant and does not count.
    shares = pd.Series([0.289571, np.nan, 0.402068])
    moes = pd.Series([0.003832, 0.01, 0.014862])
    result = significant_difference(shares, ARLINGTON, moe1=moes,
                                    moe2=ARLINGTON_MOE, method='bonferroni')
    assert result.tolist() == [True, False, False]
    nothing = significant_difference(pd.Series([np.nan]), 0, moe1=1, moe2=1,
                                     method='holm')
    assert nothing.tolist() == [False]


def test_significant_difference_correction_array() -> None:
    result = significant_difference(np.array([0.289571, 0.402068]), ARLINGTON,
                                    moe1=np.array([0.003832, 0.014862]),
                                    moe2=ARLINGTON_MOE, method='bonferroni')
    assert isinstance(result, np.ndarray)
    assert result.tolist() == [True, False]


@pytest.mark.parametrize(('method', 'expected'), [
    # p-values 0.005, 0.01, 0.03, 0.04 at alpha 0.05, as statsmodels'
    # multipletests decides them.
    ('bonferroni', [True, False, False, True]),
    ('holm', [True, False, False, True]),
    ('fdr_bh', [True, True, True, True]),
])
def test_corrections_match_statsmodels(method, expected) -> None:
    p_values = np.array([0.01, 0.04, 0.03, 0.005])
    assert _reject(p_values, 0.05, method).tolist() == expected


def test_holm_stops_at_first_failure() -> None:
    # 0.04 fails 0.05/2, so 0.045 is not tested against 0.05.
    assert _reject(np.array([0.04, 0.045]), 0.05, 'holm').tolist() == [False, False]
    # Benjamini-Hochberg accepts both: 0.045 <= 0.05.
    assert _reject(np.array([0.04, 0.045]), 0.05, 'fdr_bh').tolist() == [True, True]
    assert _reject(np.array([0.5, 0.6]), 0.05, 'fdr_bh').tolist() == [False, False]


def test_unknown_correction() -> None:
    with pytest.raises(ValueError, match="Unknown correction 'sidak'"):
        significant_difference(1, 2, moe1=1, moe2=1, method='sidak')
    with pytest.raises(ValueError, match='Unsupported confidence level'):
        significant_difference(1, 2, moe1=1, moe2=1, confidence=80,
                               method='holm')


# ----------------------------------------------------------------------
# Replicate estimates


def test_replicate_moe() -> None:
    # Every replicate off by 3: 1.645 * sqrt(4/80 * 80 * 9).
    replicates = [103, 97] * 40
    moe = replicate_moe(100, replicates)
    assert isinstance(moe, float)
    assert math.isclose(moe, 1.645 * 6)
    assert math.isclose(replicate_moe(100, replicates, confidence=95), 1.96 * 6)
    assert replicate_moe(100, [100] * 80) == 0


def test_replicate_moe_shapes() -> None:
    estimates = pd.Series([100, 50], index=['a', 'b'], name='jobs')
    replicates = pd.DataFrame([[103, 97] * 40, [51, 49] * 40], index=['a', 'b'])
    moes = replicate_moe(estimates, replicates)
    assert moes.index.tolist() == ['a', 'b']
    assert np.allclose(moes, [1.645 * 6, 1.645 * 2])
    array = replicate_moe(estimates.to_numpy(), replicates.to_numpy())
    assert isinstance(array, np.ndarray)
    assert np.allclose(array, moes)


def test_replicate_moe_mismatches() -> None:
    estimates = pd.Series([100, 50], index=['a', 'b'])
    with pytest.raises(ValueError, match='different indexes'):
        replicate_moe(estimates, pd.DataFrame(np.ones((2, 80))))
    # One replicate for each estimate is not 80 replicates of each.
    with pytest.raises(ValueError, match='along the last axis'):
        replicate_moe(np.ones(80), np.ones(80))
    with pytest.raises(ValueError, match='along the last axis'):
        replicate_moe(100, [])
