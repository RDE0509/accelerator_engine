# Data dictionary: Property master (`property_master` v1.0.0)

What the property is and where it is: identity, type, status, primary address with ISO country code and coordinates, and headline gross and net areas in the canonical unit.

- Business key: `property_id`
- Rule set version: `property_master-1.0.0-f66e77746081`
- Generated from `src/rda/pipeline/templates/property_master.yaml` by `python -m tools.docs.data_dictionary`.

## Fields

| Field | Type | Required | Description | Synonyms (examples) | Allowed values | PII (method) |
|---|---|:---:|---|---|---|---|
| `property_id` | string | yes | Unique identifier of the property. | property id, prop id, property ref, property reference, property code, asset id ... |  |  |
| `property_code` | string |  | Short business code of the property. | code, short code, asset code |  |  |
| `property_name` | string | yes | Name of the property. | property name, name, building name, project name, asset name, development name ... |  |  |
| `parent_property_id` | string |  | Parent asset when assets are grouped (portfolio or project). | parent property id, parent id, parent asset, portfolio id, parent property |  |  |
| `asset_level` | string |  | Level in the hierarchy (portfolio, property, building, unit, land). | asset level, level, hierarchy level | asset_level |  |
| `property_type` | string |  | Main type of the property. | property type, type, asset type, asset class, category, segment | property_type |  |
| `property_subtype` | string |  | Sub-type of the property. | property subtype, subtype, sub type, sub category |  |  |
| `primary_use` | string |  | Primary use of the property. | primary use, use, usage, land use |  |  |
| `property_status` | string |  | Lifecycle status of the property. | property status, status, asset status, lifecycle status | property_status |  |
| `acquisition_date` | date |  | Date the property was acquired. | acquisition date, acquired on, purchase date, acquired, date acquired |  |  |
| `address_line_1` | string |  | First line of the property's primary address (property addresses are not personal data). | address line 1, address, address1, street, street address, property address ... |  |  |
| `address_line_2` | string |  | Second line of the primary address. | address line 2, address2 |  |  |
| `locality` | string |  |  | locality, area, neighbourhood, neighborhood, community, suburb |  |  |
| `city` | string |  |  | city, town, municipality |  |  |
| `state_province` | string |  |  | state, province, state province, region, emirate, county |  |  |
| `postal_code` | string |  |  | postal code, postcode, post code, zip, zip code, pin code ... |  |  |
| `country_code` | country_code |  | ISO 3166-1 alpha-2 country code. | country, country code, nation, iso country |  |  |
| `latitude` | decimal |  |  | latitude, lat |  |  |
| `longitude` | decimal |  |  | longitude, lon, lng, long |  |  |
| `gross_area` | area |  | Gross floor area of the property. Unit field: `area_unit`. | gross area, gross floor area, gfa, built up area, total area, builtup area ... |  |  |
| `net_area` | area |  | Net lettable or usable area of the property. Unit field: `area_unit`. | net area, nla, net lettable area, carpet area, net internal area, nia ... |  |  |
| `area_unit` | string |  |  | area unit, unit of measure, uom, area uom, measurement unit, area unit code ... | area_unit |  |
| `number_of_floors` | integer |  |  | number of floors, floors, no of floors, storeys, floor count |  |  |
| `construction_year` | integer |  |  | construction year, year built, built year, completion year, year of construction |  |  |
| `external_property_ref` | string |  |  | external ref, external property ref, external reference, legacy id, crm id |  |  |
| `source_system` | string |  |  | source system, system, source, origin system |  |  |
| `source_record_id` | string |  |  | source record id, source id, record id, external id, original id |  |  |

## Rules

| Id | Check | Fields | Action | Message |
|---|---|---|---|---|
| `PM_ID_UNIQUE` | unique | property_id | block | Property id {property_id} appears more than once in this file. |
| `PM_REQUIRED` | required | property_id, property_name | quarantine | Property id or property name is missing. |
| `PM_TYPE_APPROVED` | in_set | property_type | warn | Property type '{property_type}' is not in the approved list. |
| `PM_STATUS_APPROVED` | in_set | property_status | warn | Property status '{property_status}' is not in the approved list. |
| `PM_COUNTRY_ISO` | in_set | country_code | quarantine | Country is not a valid ISO 3166 alpha-2 code. |
| `PM_LAT_RANGE` | range | latitude | flag | Latitude is outside -90 to 90. |
| `PM_LON_RANGE` | range | longitude | flag | Longitude is outside -180 to 180. |
| `PM_NET_LE_GROSS` | cross_field | net_area, gross_area | flag | Net area is larger than gross area under the configured area definition. |
| `PM_AREA_ONE_UNIT` | in_set | area_unit | convert | Area given in another unit was converted to the canonical unit. |
| `PM_YEAR_RANGE` | range | construction_year | flag | Construction year {construction_year} is not plausible. |
| `PM_KEY_NOT_PUBLISHED` | exists_in_target | property_id | warn | Property {property_id} was already published by an earlier run. |

## Plausibility bands (flag only)

| Field | Min | Max | When |
|---|---:|---:|---|
| `latitude` | -90.0 | 90.0 |  |
| `longitude` | -180.0 | 180.0 |  |
| `gross_area` | 10.0 | 2000000.0 |  |
| `net_area` | 10.0 | 2000000.0 |  |
| `number_of_floors` | 1.0 | 200.0 |  |
| `construction_year` | 1800.0 | 2100.0 |  |

## Derived checks

| Name | Expression | Description |
|---|---|---|
| `net_to_gross` | `net_area / gross_area` | Net-to-gross area ratio. |

## Glossary

- **Property**: A managed real estate asset (plot, building or project) identified by property_id. (fields: property_id, property_name)
- **Asset level**: Position in the hierarchy Portfolio > Property > Building > Unit. (fields: asset_level, parent_property_id)
- **Gross area**: Floor area including walls, in the canonical unit. (fields: gross_area)
- **Net area**: Usable or lettable area excluding walls, in the canonical unit. (fields: net_area)
