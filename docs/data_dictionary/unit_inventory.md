# Data dictionary: Unit inventory (`unit_inventory` v1.0.0)

What space exists: every unit in a property with its type, floor, rooms, net and gross area, status and price. Areas are stored in the canonical unit (square metres by default) with gross and net area kept separately.

- Business key: `property_id + unit_id`
- Rule set version: `unit_inventory-1.0.0-47a673621bf1`
- Generated from `src/rda/pipeline/templates/unit_inventory.yaml` by `python -m tools.docs.data_dictionary`.

## Fields

| Field | Type | Required | Description | Synonyms (examples) | Allowed values | PII (method) |
|---|---|:---:|---|---|---|---|
| `property_id` | string | yes | Identifier of the property (building or project) the unit belongs to. | property id, prop id, property ref, property reference, property code, asset id ... |  |  |
| `unit_id` | string | yes | Identifier of the unit within its property (flat, shop or office number). | unit name, unit id, unit no, unit number, unit ref, unit reference ... |  |  |
| `building_id` | string |  | Building or tower inside the property, when the property has several. | building, tower, block, building code, tower name, wing |  |  |
| `unit_type` | string |  | Kind of unit (studio, apartment, 2br, office, retail...). | unit type, type, configuration, bhk, typology, layout ... | unit_type |  |
| `floor_number` | integer |  | Floor the unit is on (0 = ground, negative = basement). | floor, level, floor no, floor number, storey, story ... |  |  |
| `bedrooms` | integer |  | Number of bedrooms. | beds, bedrooms, br, bed, no of bedrooms, number of bedrooms ... |  |  |
| `bathrooms` | decimal |  | Number of bathrooms (half baths allowed). | baths, bathrooms, ba, bath, no of bathrooms, bathroom count ... |  |  |
| `net_area` | area |  | Net (carpet / usable) floor area of the unit, excluding walls. Canonical unit after conversion. Unit field: `area_unit`. | carpet area, net area, usable area, nia, net internal area, net sqft ... |  |  |
| `gross_area` | area |  | Gross (built-up) floor area including walls. Canonical unit after conversion. Unit field: `area_unit`. | built up area, gross area, super area, total area, builtup area, built-up area ... |  |  |
| `area_unit` | string |  | Unit of the area values in this row (sqm or sqft). After conversion always the canonical unit. | area unit, unit of measure, uom, area uom, measurement unit, area unit code ... | area_unit |  |
| `parking_spaces` | integer |  | Number of parking spaces attached to the unit. | parking, car parks, parking slots, parking spaces, car park, parking bays |  |  |
| `occupancy_status` | string |  | Whether the unit is available, occupied, reserved, sold and so on. | status, unit status, occupancy, availability, occupancy status, availability status | unit_status |  |
| `list_price` | money |  | Asking or list price of the unit in the row's currency. Currency field: `currency`. | price, asking price, list price, sale price, base price, unit price ... |  |  |
| `currency` | currency_code |  | ISO 4217 currency of list_price. | currency, ccy, currency code, cur, curr |  |  |
| `source_system` | string |  | System that supplied the record. | source system, system, source, origin system |  |  |
| `source_record_id` | string |  | Original identifier of the record in the source system. | source record id, source id, record id, external id, original id |  |  |

## Rules

| Id | Check | Fields | Action | Message |
|---|---|---|---|---|
| `UI_UNIT_UNIQUE` | unique | property_id, unit_id | block | Unit {unit_id} appears more than once for property {property_id} in this file. |
| `UI_KEYS_REQUIRED` | required | property_id, unit_id | quarantine | Property id or unit id is missing, so the unit cannot be identified. |
| `UI_NET_LE_GROSS` | cross_field | net_area, gross_area | flag | Net area is larger than gross area under the configured area definition. |
| `UI_AREA_ONE_UNIT` | in_set | area_unit | convert | Area given in another unit was converted to the canonical unit. |
| `UI_STATUS_APPROVED` | in_set | occupancy_status | warn | Occupancy status '{occupancy_status}' is not in the approved list. |
| `UI_TYPE_APPROVED` | in_set | unit_type | warn | Unit type '{unit_type}' is not in the approved list. |
| `UI_PRICE_POSITIVE` | range | list_price | flag | List price is zero or negative. |
| `UI_CURRENCY_ISO` | in_set | currency | quarantine | Currency is not a valid ISO 4217 code. |
| `UI_FLOOR_RANGE` | range | floor_number | flag | Floor number {floor_number} is outside the plausible range -5 to 200. |
| `UI_KEY_NOT_PUBLISHED` | exists_in_target | property_id, unit_id | warn | Unit {unit_id} of property {property_id} was already published by an earlier run. |

## Plausibility bands (flag only)

| Field | Min | Max | When |
|---|---:|---:|---|
| `floor_number` | -5.0 | 200.0 |  |
| `bedrooms` | 0.0 | 10.0 |  |
| `bathrooms` | 0.0 | 10.0 |  |
| `net_area` | 10.0 | 5000.0 |  |
| `net_area` | 12.0 | 120.0 | {'bedrooms': 0} |
| `net_area` | 25.0 | 160.0 | {'bedrooms': 1} |
| `net_area` | 37.0 | 232.0 | {'bedrooms': 2} |
| `net_area` | 55.0 | 350.0 | {'bedrooms': 3} |
| `gross_area` | 10.0 | 6000.0 |  |
| `parking_spaces` | 0.0 | 10.0 |  |

## Derived checks

| Name | Expression | Description |
|---|---|---|
| `price_per_area` | `list_price / gross_area` | List price per canonical area unit (gross). |
| `net_to_gross` | `net_area / gross_area` | Net-to-gross area ratio (efficiency); above 1 means net is larger than gross. |

## Glossary

- **Property**: A managed real estate asset (a building, project or site) identified by property_id. (fields: property_id)
- **Unit**: A single space inside a property that can be sold or let (flat, shop, office). (fields: unit_id, unit_type)
- **Net area**: Usable floor area excluding walls (carpet area; IPMS-style net internal area). (fields: net_area)
- **Gross area**: Floor area including walls (built-up area; IPMS-style gross internal area). (fields: gross_area)
- **Occupancy status**: The current use of a unit, from the approved unit_status list. (fields: occupancy_status)
