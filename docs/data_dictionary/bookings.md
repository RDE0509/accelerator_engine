# Data dictionary: Bookings (`bookings` v1.0.0)

Sale bookings of units: who booked which unit, when, at what price and on which payment plan.

- Business key: `booking_id`
- Rule set version: `bookings-1.0.0-c9b3772af62e`
- Generated from `src/rda/pipeline/templates/bookings.yaml` by `python -m tools.docs.data_dictionary`.

## Fields

| Field | Type | Required | Description | Synonyms (examples) | Allowed values | PII (method) |
|---|---|:---:|---|---|---|---|
| `booking_id` | string | yes | Unique identifier of the booking. | booking id, booking no, booking number, booking ref, booking reference, reservation id ... |  |  |
| `property_id` | string | yes |  | property id, prop id, property ref, property reference, property code, asset id ... |  |  |
| `unit_id` | string | yes |  | unit id, unit no, unit number, unit ref, unit reference, flat no ... |  |  |
| `buyer_name` | string |  | Name of the (primary) buyer. | buyer name, buyer, customer name, purchaser, purchaser name, client name ... |  | person_name (mask) |
| `buyer_email` | email |  |  | buyer email, email, customer email, email address, email id |  | email (tokenise) |
| `buyer_phone` | phone |  |  | buyer phone, phone, mobile, customer phone, contact number, mobile number ... |  | phone (mask) |
| `buyer_id_number` | string |  | National ID or passport number of the buyer. | buyer id number, id number, national id, passport no, passport number, id no ... |  | national_id (tokenise) |
| `buyer_address` | string |  |  | buyer address, customer address, correspondence address, mailing address, home address |  | address (drop) |
| `booking_date` | date | yes |  | booking date, date of booking, booked on, reservation date, booking dt, date |  |  |
| `booking_price` | money |  | Agreed booking (sale) price. Currency field: `currency`. | booking price, price, sale price, agreed price, deal value, unit price ... |  |  |
| `currency` | currency_code |  |  | currency, ccy, currency code, cur, curr |  |  |
| `payment_plan` | string |  |  | payment plan, plan, payment terms, payment scheme, finance plan | payment_plan |  |
| `booking_status` | string |  |  | booking status, status, deal status, sale status, transaction status | booking_status |  |
| `agent_name` | string |  | Sales agent or broker (business contact, not treated as personal data by default). | agent, agent name, broker, broker name, sales agent, sales person ... |  |  |
| `source_system` | string |  |  | source system, system, source, origin system |  |  |
| `source_record_id` | string |  |  | source record id, source id, record id, external id, original id |  |  |

## Rules

| Id | Check | Fields | Action | Message |
|---|---|---|---|---|
| `BK_ID_UNIQUE` | unique | booking_id | quarantine | Booking id {booking_id} appears more than once in this file. |
| `BK_REQUIRED` | required | booking_id, property_id, unit_id | quarantine | Booking id, property id or unit id is missing. |
| `BK_DATE_VALID` | required | booking_date | quarantine | Booking date is missing or is not a valid date. |
| `BK_DATE_IN_PERIOD` | period | booking_date | quarantine | Booking date is outside the configured reporting period. |
| `BK_PRICE_POSITIVE` | range (when `booking_status <> 'cancelled'`) | booking_price | quarantine | Booking price is missing, zero or negative. |
| `BK_STATUS_APPROVED` | in_set | booking_status | warn | Booking status '{booking_status}' is not in the approved list. |
| `BK_PLAN_APPROVED` | in_set | payment_plan | warn | Payment plan '{payment_plan}' is not in the approved list. |
| `BK_CURRENCY_ISO` | in_set | currency | quarantine | Currency is not a valid ISO 4217 code. |
| `BK_UNIT_SOLD_ONCE_IN_FILE` | unique (when `booking_status IN ('sold', 'booked', 'agreement_signed')`) | property_id, unit_id | quarantine | Unit {unit_id} of property {property_id} is booked or sold more than once in this file. |
| `BK_UNIT_NOT_ALREADY_SOLD` | exists_in_target (when `booking_status IN ('sold', 'booked', 'agreement_signed')`) | property_id, unit_id | quarantine | Unit {unit_id} of property {property_id} was already booked or sold in an earlier load. |
| `BK_KEY_NOT_PUBLISHED` | exists_in_target | booking_id | warn | Booking {booking_id} was already published by an earlier run. |

## Glossary

- **Booking**: A buyer's reservation or purchase of a unit at an agreed price. (fields: booking_id, booking_date, booking_status)
- **Payment plan**: How the booking price is paid (full payment, construction-linked, time-linked...). (fields: payment_plan)
- **Buyer**: The person who books the unit. Personal data; always protected in published data. (fields: buyer_name, buyer_email, buyer_phone, buyer_id_number, buyer_address)
