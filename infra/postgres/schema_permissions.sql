REVOKE CONNECT, TEMPORARY ON DATABASE urban_mobility FROM PUBLIC;

GRANT CONNECT ON DATABASE urban_mobility
TO mobility_loader, mobility_reader;

GRANT TEMPORARY ON DATABASE urban_mobility
TO mobility_loader;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION mobility_admin;
CREATE SCHEMA IF NOT EXISTS streaming AUTHORIZATION mobility_admin;
CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION mobility_admin;

GRANT USAGE ON SCHEMA analytics, streaming, ops
TO mobility_loader;

GRANT USAGE ON SCHEMA analytics, streaming
TO mobility_reader;

GRANT SELECT, INSERT, UPDATE, DELETE
ON ALL TABLES IN SCHEMA analytics, streaming
TO mobility_loader;

GRANT SELECT, INSERT, UPDATE
ON ALL TABLES IN SCHEMA ops
TO mobility_loader;

GRANT SELECT
ON ALL TABLES IN SCHEMA analytics, streaming
TO mobility_reader;

GRANT USAGE, SELECT
ON ALL SEQUENCES IN SCHEMA analytics, streaming, ops
TO mobility_loader;

ALTER DEFAULT PRIVILEGES FOR ROLE mobility_admin
IN SCHEMA analytics, streaming
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES
TO mobility_loader;

ALTER DEFAULT PRIVILEGES FOR ROLE mobility_admin
IN SCHEMA ops
GRANT SELECT, INSERT, UPDATE ON TABLES
TO mobility_loader;

ALTER DEFAULT PRIVILEGES FOR ROLE mobility_admin
IN SCHEMA analytics, streaming
GRANT SELECT ON TABLES TO mobility_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE mobility_admin
IN SCHEMA analytics, streaming, ops
GRANT USAGE, SELECT ON SEQUENCES TO mobility_loader;
