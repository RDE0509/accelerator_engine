# Data dictionary: Rent roll (`rent_roll` v1.0.0)

The position of each unit on a reporting date: status, tenant, lease dates and the contracted rent that applies on that date.

- Business key: `property_id + unit_id + lease_start`
- Rule set version: `rent_roll-1.0.0-8fba6e222c14`
- Generated from `src/rda/pipeline/templates/rent_roll.yaml` by `python -m tools.docs.data_dictionary`.

## Fields

| Field | Type | Required | Description | Synonyms (examples) | Allowed values | PII (method) |
|---|---|:---:|---|---|---|---|
| `property_id` | string | yes |  | property id, prop id, property ref, property reference, property code, asset id ... |  |  |
| `unit_id` | string | yes |  | unit id, unit no, unit number, unit ref, unit reference, flat no ... |  |  |
| `lease_id` | string |  | Identifier of the lease agreement. | lease id, lease no, lease number, lease ref, contract id, contract no ... |  |  |
| `tenant_id` | string |  | Identifier of the tenant record (not personal data by itself). | tenant id, tenant code, tenant no, lessee id, customer id |  |  |
| `tenant_name` | string |  | Name of the tenant. | tenant name, tenant, lessee, occupant, lessee name, occupant name |  | person_name (mask) |
| `tenant_email` | email |  |  | tenant email, email, email address, lessee email, contact email |  | email (tokenise) |
| `tenant_phone` | phone |  |  | tenant phone, phone, mobile, contact number, telephone, tenant mobile |  | phone (mask) |
| `unit_status` | string |  | Occupancy position of the unit on the reporting date. | status, unit status, occupancy, occupancy status, lease status | lease_status |  |
| `lease_start` | date | yes | First day of the lease. | lease start, lease start date, start date, commencement date, start, from date ... |  |  |
| `lease_end` | date |  | Last day of the lease. | lease end, lease end date, end date, expiry date, expiry, to date ... |  |  |
| `contracted_rent` | money |  | Contracted rent applicable on the reporting date. Currency field: `currency`. | rent, contracted rent, current rent, monthly rent, base rent, passing rent ... |  |  |
| `rent_frequency` | string |  |  | rent frequency, frequency, billing frequency, payment frequency, rent period | rent_frequency |  |
| `currency` | currency_code |  |  | currency, ccy, currency code, cur, curr |  |  |
| `deposit_amount` | money |  |  Currency field: `currency`. | deposit, security deposit, deposit amount |  |  |
| `net_area` | area |  |  Unit field: `area_unit`. | net area, carpet area, area, leased area, lettable area, net internal area ... |  |  |
| `area_unit` | string |  |  | area unit, unit of measure, uom, area uom, measurement unit, area unit code ... | area_unit |  |
| `reporting_date` | date | yes | The date the rent roll position refers to. | reporting date, as of date, as at date, report date, snapshot date, position date ... |  |  |
| `source_system` | string |  |  | source system, system, source, origin system |  |  |
| `source_record_id` | string |  |  | source record id, source id, record id, external id, original id |  |  |

## Rules

| Id | Check | Fields | Action | Message |
|---|---|---|---|---|
| `RR_KEY_UNIQUE` | unique | property_id, unit_id, lease_start | quarantine | Unit {unit_id} of property {property_id} has more than one row for the same lease start. |
| `RR_REQUIRED` | required | property_id, unit_id, lease_start, reporting_date | quarantine | Property id, unit id, lease start or reporting date is missing or not a valid date. |
| `RR_LEASE_ORDER` | date_order | lease_start, lease_end | quarantine | Lease end date is not after the lease start date. |
| `RR_RENT_POSITIVE` | range (when `unit_status = 'occupied'`) | contracted_rent | quarantine | Occupied unit has a missing, zero or negative contracted rent. |
| `RR_STATUS_APPROVED` | in_set | unit_status | warn | Unit status '{unit_status}' is not in the approved list. |
| `RR_CURRENCY_ISO` | in_set | currency | quarantine | Currency is not a valid ISO 4217 code. |
| `RR_REPORTING_PERIOD` | period | reporting_date | warn | Reporting date is outside the configured reporting period. |
| `RR_AREA_ONE_UNIT` | in_set | area_unit | convert | Area given in another unit was converted to the canonical unit. |
| `RR_OCCUPIED_HAS_TENANT` | required (when `unit_status = 'occupied'`) | tenant_name | flag | Unit is occupied but no tenant name is given. |
| `RR_KEY_NOT_PUBLISHED` | exists_in_target | property_id, unit_id, lease_start | warn | This unit and lease start were already published by an earlier run. |

## Plausibility bands (flag only)

| Field | Min | Max | When |
|---|---:|---:|---|
| `net_area` | 5.0 | 20000.0 |  |

## Derived checks

| Name | Expression | Description |
|---|---|---|
| `is_occupied` | `CASE WHEN unit_status = 'occupied' THEN 1.0 ELSE 0.0 END` | 1 when the unit is occupied; its mean is the occupancy rate. |
| `rent_per_area` | `contracted_rent / net_area` | Contracted rent per canonical area unit. |

## Glossary

- **Contracted rent**: Rent agreed in the lease that applies on the reporting date; not rent collected. (fields: contracted_rent)
- **Lease term**: The period between lease start and lease end. (fields: lease_start, lease_end)
- **Occupancy**: Whether a unit is occupied on the reporting date; occupancy rate = occupied / all units. (fields: unit_status)
- **Property**: A managed real estate asset identified by property_id. (fields: property_id)
