#!/bin/sh
# Demo source + target database roles.
#   rda_reader: read-only role used by database-source datasets (session default read-only as well)
#   rda_writer: owns the target schemas `published` and `quarantine` (append-only loads by the engine)
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE rda_reader LOGIN PASSWORD '${RDA_SOURCE_READER_PASSWORD}';
ALTER ROLE rda_reader SET default_transaction_read_only = on;
CREATE ROLE rda_writer LOGIN PASSWORD '${RDA_TARGET_WRITER_PASSWORD}';
CREATE SCHEMA source_demo;
CREATE SCHEMA published AUTHORIZATION rda_writer;
CREATE SCHEMA quarantine AUTHORIZATION rda_writer;
GRANT USAGE ON SCHEMA source_demo TO rda_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA source_demo GRANT SELECT ON TABLES TO rda_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
