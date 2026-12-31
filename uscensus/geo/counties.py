"""County code changes since 1990, and recoding county data from one
year's counties to a later year's.

Counties rarely change, but enough have since 1990 to break joins across
years: Shannon County, South Dakota became Oglala Lakota County (46113
to 46102), Valdez-Cordova Census Area, Alaska split into Chugach and
Copper River, and in 2022 Connecticut's eight counties were replaced by
nine planning regions.

 * `county_changes`: the changes, from the Census Bureau's list of
   substantial changes to counties, with the share of each old county's
   population that went to each new one.
 * `county_crosswalk`: the old-to-new weights between two years,
   following chains of changes.
 * `recode_counties`: recode a DataFrame of county data to a later
   year's counties, splitting counts by population where a county split.

Years are the years whose geography is as of January 1, as in the ACS
and the decennial census: a change effective July 1, 2015 first appears
in 2016 data.  The Population Estimates' vintage Y uses the geography of
the following January, so pass Y + 1 for it.

Only changes of codes are covered.  Boundary changes that kept both
counties' codes (e.g. Virginia's annexations by independent cities)
aren't, so data for those counties isn't adjusted.
"""
from collections.abc import Sequence

import pandas as pd

from uscensus.geo.crosswalk import apply_crosswalk

# The changes: (first year, effective date, from GEOID, from name, to
# GEOID, to name, population moving, from county's population, kind).
# The weight of each is the share of the old county's population that
# moved, from the Census Bureau's notes on each change
# (https://www.census.gov/programs-surveys/geography/technical-documentation/county-changes.html)
# and the census nearest it:
#  - 1990s Alaska: the 1990 populations of the parts given in the notes,
#    or the 2000 census where the notes don't give them (Denali).
#  - Broomfield: the detached populations in the notes, over the 2000
#    census populations of the counties.
#  - 2007-2013 Alaska: the notes' populations, which add up to the 2000
#    and 2010 census populations of the old areas.
#  - Valdez-Cordova: the 2020 census populations of the new areas.
#  - Connecticut: the 2020 census populations of its towns, which lie
#    within both the old counties and the planning regions.
# A county that kept its code but lost territory maps partly to itself.
_CHANGES = [
    (1991, '1990-12-07', '02290', 'Yukon-Koyukuk Census Area', '02068',
     'Denali Borough', 1893, 8444, 'created from part'),
    (1991, '1990-12-07', '02290', 'Yukon-Koyukuk Census Area', '02290',
     'Yukon-Koyukuk Census Area', 6551, 8444, 'lost part'),
    (1993, '1992-09-22', '02231', 'Skagway-Yakutat-Angoon Census Area',
     '02232', 'Skagway-Hoonah-Angoon Census Area', 3679, 4404, 'split'),
    (1993, '1992-09-22', '02231', 'Skagway-Yakutat-Angoon Census Area',
     '02282', 'Yakutat City and Borough', 725, 4404, 'split'),
    (1996, '1995-06-30', '51780', 'South Boston city', '51083',
     'Halifax County', 1, 1, 'merged'),
    (1998, '1997-07-22', '12025', 'Dade County', '12086',
     'Miami-Dade County', 1, 1, 'renamed'),
    # Gallatin County (30031) took an unpopulated part.
    (1998, '1997-11-07', '30113', 'Yellowstone National Park', '30067',
     'Park County', 52, 52, 'merged'),
    (2002, '2001-07-01', '51560', 'Clifton Forge city', '51005',
     'Alleghany County', 1, 1, 'merged'),
    (2002, '2001-11-15', '08001', 'Adams County', '08014',
     'Broomfield County', 15870, 363857, 'created from part'),
    (2002, '2001-11-15', '08001', 'Adams County', '08001',
     'Adams County', 363857 - 15870, 363857, 'lost part'),
    (2002, '2001-11-15', '08013', 'Boulder County', '08014',
     'Broomfield County', 21512, 291288, 'created from part'),
    (2002, '2001-11-15', '08013', 'Boulder County', '08013',
     'Boulder County', 291288 - 21512, 291288, 'lost part'),
    (2002, '2001-11-15', '08059', 'Jefferson County', '08014',
     'Broomfield County', 1726, 527056, 'created from part'),
    (2002, '2001-11-15', '08059', 'Jefferson County', '08059',
     'Jefferson County', 527056 - 1726, 527056, 'lost part'),
    (2002, '2001-11-15', '08123', 'Weld County', '08014',
     'Broomfield County', 69, 180936, 'created from part'),
    (2002, '2001-11-15', '08123', 'Weld County', '08123',
     'Weld County', 180936 - 69, 180936, 'lost part'),
    (2008, '2007-06-20', '02232', 'Skagway-Hoonah-Angoon Census Area',
     '02230', 'Skagway Municipality', 862, 3436, 'split'),
    (2008, '2007-06-20', '02232', 'Skagway-Hoonah-Angoon Census Area',
     '02105', 'Hoonah-Angoon Census Area', 2574, 3436, 'split'),
    # Outer Ketchikan went to Ketchikan Gateway Borough, Meyers Chuck to
    # Wrangell (the rest of the 2000 population), and the remainder was
    # renamed.
    (2009, '2008-05-19', '02201',
     'Prince of Wales-Outer Ketchikan Census Area', '02198',
     'Prince of Wales-Hyder Census Area', 6115, 6146, 'split'),
    (2009, '2008-05-19', '02201',
     'Prince of Wales-Outer Ketchikan Census Area', '02130',
     'Ketchikan Gateway Borough', 7, 6146, 'split'),
    (2009, '2008-06-01', '02201',
     'Prince of Wales-Outer Ketchikan Census Area', '02275',
     'Wrangell City and Borough', 24, 6146, 'split'),
    (2009, '2008-06-01', '02280', 'Wrangell-Petersburg Census Area',
     '02195', 'Petersburg Census Area', 4260, 6684, 'split'),
    (2009, '2008-06-01', '02280', 'Wrangell-Petersburg Census Area',
     '02275', 'Wrangell City and Borough', 2424, 6684, 'split'),
    (2014, '2013-01-03', '02195', 'Petersburg Census Area', '02195',
     'Petersburg Borough', 3202, 3815, 'lost part'),
    (2014, '2013-01-03', '02195', 'Petersburg Census Area', '02198',
     'Prince of Wales-Hyder Census Area', 613, 3815, 'lost part'),
    (2014, '2013-01-03', '02105', 'Hoonah-Angoon Census Area', '02195',
     'Petersburg Borough', 1, 2150, 'lost part'),
    (2014, '2013-01-03', '02105', 'Hoonah-Angoon Census Area', '02105',
     'Hoonah-Angoon Census Area', 2149, 2150, 'lost part'),
    (2014, '2013-07-01', '51515', 'Bedford city', '51019',
     'Bedford County', 1, 1, 'merged'),
    (2016, '2015-05-01', '46113', 'Shannon County', '46102',
     'Oglala Lakota County', 1, 1, 'renamed'),
    (2016, '2015-07-01', '02270', 'Wade Hampton Census Area', '02158',
     'Kusilvak Census Area', 1, 1, 'renamed'),
    (2020, '2019-01-02', '02261', 'Valdez-Cordova Census Area', '02063',
     'Chugach Census Area', 7102, 9719, 'split'),
    (2020, '2019-01-02', '02261', 'Valdez-Cordova Census Area', '02066',
     'Copper River Census Area', 2617, 9719, 'split'),
    # Connecticut's planning regions are used from 2022 data on.
    *[(2022, '2022-06-06', old, old_name, new, new_name, pop, total,
       'replaced') for old, old_name, new, new_name, pop, total in [
        ('09001', 'Fairfield County', '09120',
         'Greater Bridgeport Planning Region', 325778, 957419),
        ('09001', 'Fairfield County', '09140',
         'Naugatuck Valley Planning Region', 40869, 957419),
        ('09001', 'Fairfield County', '09190',
         'Western Connecticut Planning Region', 590772, 957419),
        ('09003', 'Hartford County', '09110', 'Capitol Planning Region',
         827245, 899498),
        ('09003', 'Hartford County', '09140',
         'Naugatuck Valley Planning Region', 60833, 899498),
        ('09003', 'Hartford County', '09160',
         'Northwest Hills Planning Region', 11420, 899498),
        ('09005', 'Litchfield County', '09140',
         'Naugatuck Valley Planning Region', 54326, 185186),
        ('09005', 'Litchfield County', '09160',
         'Northwest Hills Planning Region', 101083, 185186),
        ('09005', 'Litchfield County', '09190',
         'Western Connecticut Planning Region', 29777, 185186),
        ('09007', 'Middlesex County', '09130',
         'Lower Connecticut River Valley Planning Region', 164245, 164245),
        ('09009', 'New Haven County', '09140',
         'Naugatuck Valley Planning Region', 294348, 864835),
        ('09009', 'New Haven County', '09170',
         'South Central Connecticut Planning Region', 570487, 864835),
        ('09011', 'New London County', '09130',
         'Lower Connecticut River Valley Planning Region', 9980, 268555),
        ('09011', 'New London County', '09150',
         'Northeastern Connecticut Planning Region', 2570, 268555),
        ('09011', 'New London County', '09180',
         'Southeastern Connecticut Planning Region', 256005, 268555),
        ('09013', 'Tolland County', '09110', 'Capitol Planning Region',
         149003, 149788),
        ('09013', 'Tolland County', '09150',
         'Northeastern Connecticut Planning Region', 785, 149788),
        ('09015', 'Windham County', '09150',
         'Northeastern Connecticut Planning Region', 91993, 116418),
        ('09015', 'Windham County', '09180',
         'Southeastern Connecticut Planning Region', 24425, 116418),
    ]],
]


def county_changes() -> pd.DataFrame:
    """Return the county code changes since 1990.

    Returns:
        A DataFrame with a row for each old county and new county it
        (partly) became: `FIRST_YEAR` (the first year of data with the
        new county), `EFFECTIVE` (the legal date), `FROM_GEOID`,
        `FROM_NAME`, `TO_GEOID`, `TO_NAME`, `POPULATION` (moving),
        `FROM_POPULATION`, `WEIGHT` (the share of the old county's
        population that moved) and `KIND` ('renamed', 'merged',
        'split', 'created from part', 'lost part' or 'replaced').
    """
    df = pd.DataFrame(_CHANGES, columns=[
        'FIRST_YEAR', 'EFFECTIVE', 'FROM_GEOID', 'FROM_NAME', 'TO_GEOID',
        'TO_NAME', 'POPULATION', 'FROM_POPULATION', 'KIND'])
    df['EFFECTIVE'] = pd.to_datetime(df['EFFECTIVE']).dt.date
    df['WEIGHT'] = df['POPULATION'] / df['FROM_POPULATION']
    return df[['FIRST_YEAR', 'EFFECTIVE', 'FROM_GEOID', 'FROM_NAME',
               'TO_GEOID', 'TO_NAME', 'POPULATION', 'FROM_POPULATION',
               'WEIGHT', 'KIND']]


def county_crosswalk(from_year: int, to_year: int) -> pd.DataFrame:
    """Return the weights from `from_year`'s counties to `to_year`'s, for
    the counties that changed in between.

    Chains of changes are followed: Skagway-Yakutat-Angoon (1992) data
    maps to Yakutat, Skagway and Hoonah-Angoon in 2010.  Counties that
    didn't change aren't listed; they map to themselves.

    Args:
        from_year: The year of the data's counties.
        to_year: The year to recode them to, no earlier than
            `from_year`.

    Returns:
        A DataFrame with `FROM_GEOID`, `TO_GEOID` and `WEIGHT`, the
        share of the old county's population in the new one.  Each old
        county's weights add up to 1.

    Raises:
        ValueError: `to_year` is before `from_year`.
    """
    if to_year < from_year:
        raise ValueError('Recoding to earlier counties is not supported: '
                         f'to_year ({to_year}) is before from_year '
                         f'({from_year})')
    changes = county_changes()
    changes = changes[(changes['FIRST_YEAR'] > from_year)
                      & (changes['FIRST_YEAR'] <= to_year)]
    # Each original county's current pieces: {county: weight}.
    pieces: dict[str, dict[str, float]] = {}
    for _, step in changes.groupby('FIRST_YEAR', sort=True):
        moves: dict[str, list[tuple[str, float]]] = {}
        for old, new, weight in zip(step['FROM_GEOID'], step['TO_GEOID'],
                                    step['WEIGHT']):
            moves.setdefault(str(old), []).append((str(new), float(weight)))
        for county in moves:
            pieces.setdefault(county, {county: 1.0})
        for original, current in pieces.items():
            moved: dict[str, float] = {}
            for county, weight in current.items():
                for to, share in moves.get(county, [(county, 1.0)]):
                    moved[to] = moved.get(to, 0.0) + weight * share
            pieces[original] = moved
    crosswalk = pd.DataFrame(
        [(original, to, weight)
         for original, current in sorted(pieces.items())
         for to, weight in sorted(current.items())
         if weight > 0],
        columns=['FROM_GEOID', 'TO_GEOID', 'WEIGHT'])
    crosswalk.attrs = {'level': 'county', 'vintage': to_year}
    return crosswalk


def recode_counties(
        df: pd.DataFrame,
        from_year: int,
        to_year: int,
        *,
        geoid: str = 'GEOID',
        counts: Sequence[str] = (),
        moes: Sequence[str] = (),
        by: str | Sequence[str] = (),
) -> pd.DataFrame:
    """Recode county data from `from_year`'s counties to `to_year`'s.

    Rows for counties that didn't change pass through.  A renamed or
    merged county's row moves to its new code; a county that split has
    its `counts` divided among the new counties by population; and the
    rows for each new county are combined, adding up their counts.

    Only count columns can be split or added up.  Recompute rates,
    shares and medians from recoded counts, or leave them: the other
    columns are kept only for a county that's one whole old county, and
    are missing otherwise.  The `state` and `county` columns, if `df`
    has them, are filled in from the new codes, and `attrs` records the
    counties of `to_year`, as `uscensus.geo.apply_crosswalk` describes,
    so the result can go on to `uscensus.geo.with_geometry`.

    Args:
        df: The data, one row per county.
        from_year: The year of the data's counties.
        to_year: The year to recode to.
        geoid: The column of five-digit county GEOIDs.  If `df` has no
            `GEOID` column, it is added, from `uscensus.geo.geoid`.
        counts: The columns of counts (people, households, dollars of
            aggregate income, ...) to split and add up.
        moes: The columns of the margins of error of counts, to move as
            `uscensus.geo.apply_crosswalk` does.
        by: The column or columns that tell apart the rows for a county,
            as for `uscensus.geo.apply_crosswalk`.

    Returns:
        A DataFrame with a row per county of `to_year` in the data, with
        the same columns.

    Raises:
        ValueError: `to_year` is before `from_year`, or `df` has more
            than one row for a county (and value of `by`).

    Example:
        ```python
        # 2021 ACS county populations, on 2022's counties (Connecticut's
        # planning regions)
        recoded = recode_counties(population, 2021, 2022,
                                  counts=['B01003_001E'])
        ```
    """
    return apply_crosswalk(df, county_crosswalk(from_year, to_year),
                           geoid=geoid, counts=counts, moes=moes, by=by,
                           level='county', vintage=to_year)
