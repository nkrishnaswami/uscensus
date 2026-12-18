from __future__ import annotations

import datetime
from enum import Enum
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field


class USCensusBaseModel(BaseModel):
    model_config = ConfigDict(extra='ignore',
                              frozen=True,
                              populate_by_name=True)


class DefaultLevel(USCensusBaseModel):
    isDefault: str = ''


class GeographyLevel(USCensusBaseModel):
    name: str
    geoLevelDisplay: str = ''
    limit: str = ''
    referenceDate: datetime.date | None = None
    requires: list[str] = Field(default_factory=list)
    wildcard: list[str] = Field(default_factory=list)
    optionalWithWCFor: str = ''


class Geography(USCensusBaseModel):
    fips: list[GeographyLevel] = Field(default_factory=list)
    default: list[DefaultLevel] = Field(default_factory=list)


class VariableValueRange(USCensusBaseModel):
    min: int | float
    max: int | float
    description: str


class VariableValues(USCensusBaseModel):
    item: dict[str, str] | None = None
    range: list[VariableValueRange] | None = None


class VariableDatetime(USCensusBaseModel):
    year: bool | None = None
    month: bool | None = None
    quarter: bool | None = None


class Variable(USCensusBaseModel):
    label: str
    concept: str = ''
    predicateType: str = ''
    group: str = ''
    limit: int = 0
    isWeight: Annotated[bool | None, Field(alias='is-weight')] = None
    suggestedWeight: Annotated[str | None,
                               Field(alias='suggested-weight')] = None
    predicateOnly: bool | None = None
    hasGeoCollectionSupport: bool | None = None
    attributes: str = ''
    required: str = ''
    universe: str = ''
    values: VariableValues | None = None
    datetime: VariableDatetime | None = None


class Variables(USCensusBaseModel):
    variables: dict[str, Variable]


class Tags(USCensusBaseModel):
    tags: list[str]


class Group(USCensusBaseModel):
    name: str
    description: str
    variables: str
    universe: str | None = None


class Groups(USCensusBaseModel):
    groups: list[Group]


class Sorts(USCensusBaseModel):
    # Every dataset checked (in 2026) has an empty list, so the entry
    # structure is unknown; keep entries as raw JSON objects.
    sorts: list[dict[str, Any]] = Field(default_factory=list)


class ExampleGeography(USCensusBaseModel):
    name: str
    exampleValue: str = ''
    geoLevelDisplay: str = ''
    referenceDate: datetime.date | None = None


class ExampleTabulate(USCensusBaseModel):
    name: str
    position: str = ''


class Examples(USCensusBaseModel):
    """Example query parts for a dataset: fields to get, tabulation
    roles, predicate values, and example values for each geography level.
    """

    get: list[str] = Field(default_factory=list)
    tabulate: list[ExampleTabulate] = Field(default_factory=list)
    predicates: dict[str, str] = Field(default_factory=dict)
    defaultGeography: list[DefaultLevel] = Field(default_factory=list)
    fips: list[ExampleGeography] = Field(default_factory=list)


class PublicPrivate(Enum):
    public = 'public'
    private = 'private'


class DcatDistribution(USCensusBaseModel):
    type_: Annotated[str, Field(alias='@type')] = ''
    accessURL: str = ''
    description: str = ''
    format: str = ''
    mediaType: str = ''
    title: str = ''


class DcatContact(USCensusBaseModel):
    fn: str = ''
    hasEmail: str = ''


class DcatDatasetType(Enum):
    # Older catalogs used the prefixed form; current ones (2026) do not.
    Dataset = 'Dataset'
    DcatDataset = 'dcat:Dataset'


class DcatDescribed(USCensusBaseModel):
    """A DCAT `Location` or `PeriodOfTime` with only a description."""

    type_: Annotated[str, Field(alias='@type')] = ''
    description: str = ''


class DcatStandard(USCensusBaseModel):
    id_: Annotated[str, Field(alias='@id')] = ''
    type_: Annotated[str, Field(alias='@type')] = ''


class Dataset(USCensusBaseModel):
    """A DCAT dataset corresponding to Census data."""

    type_: Annotated[DcatDatasetType,
                     Field(alias='@type', default=DcatDatasetType.Dataset)]
    contactPoint: DcatContact | None = None
    accessLevel: PublicPrivate | None = None
    c_dataset: list[str] = Field(default_factory=list)
    c_geographyLink: str = ''
    c_variablesLink: str = ''
    c_examplesLink: str = ''
    c_groupsLink: str = ''
    c_sorts_url: str = ''
    c_documentationLink: str = ''
    title: str = ''
    bureauCode: list[str] = Field(default_factory=list)
    description: str = ''
    distribution: list[DcatDistribution] = Field(default_factory=list)
    identifier: str = ''
    keyword: list[str] = Field(default_factory=list)
    license: str = ''
    programCode: list[str] = Field(default_factory=list)
    references: list[str] = Field(default_factory=list)
    modified: datetime.datetime | None = None
    c_vintage: int | None = None
    c_tagsLink: str | None = None
    c_isMicrodata: bool | None = None
    c_isCube: bool | None = None
    c_isAggregate: bool | None = None
    c_isAvailable: bool | None = None
    c_isTimeseries: bool | None = None
    # Strings in older catalogs; lists of described objects in current ones.
    spatial: str | list[DcatDescribed] | None = None
    temporal: str | list[DcatDescribed] | None = None


class Catalog(USCensusBaseModel):
    """A catalog for Census data API calls."""

    context: Annotated[str, Field(alias='@context')]
    id_: Annotated[str, Field(alias='@id')]
    type_: Annotated[str, Field(alias='@type')]
    # A URL string in older catalogs; a Standard object in current ones.
    conformsTo: str | DcatStandard = ''
    describedBy: str
    dataset: list[Dataset]
