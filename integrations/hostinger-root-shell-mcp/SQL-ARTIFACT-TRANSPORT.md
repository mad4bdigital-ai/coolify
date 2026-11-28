# General SQL and database import over scoped SSH

remote_database_import and remote_sql_execute accept target, staging scope, private artifact filename and SHA-256. Ordinary DDL/DML is supported within the separately approved database account's grants. No SQL is passed as a shell argument. No production write scope.

Owner setup (not performed here):
- Mount a private immutable artifact directory read-only at /run/mad4b/sql-artifacts or MIGRATION_SQL_DIR. Directory and files must be private and service-UID-owned. Plain .sql or .sql.gz, maximum 4 GiB expanded.
- Provision a separate Staging-only MariaDB user and mode-0600 client option file at the enrolled hosting user's ~/.mad4b/staging-db.cnf, outside public_html. Restrict grants to exactly the Staging schema, with escaped database wildcards. No global privileges, roles, GRANT OPTION, FILE, routine/event/trigger privileges. Independently verify existing triggers, views and definer routines cannot reach other databases; ACL inspection alone does not establish indirect isolation.
- Independently enroll staging_sql_artifact_job in trusted registry with site_uuid, operation (database_import or sql_execute), filename, sha256, database_name_sha256. Do not infer approval from SSH authentication.
- The transport compares staging and production names, verifies selected server/database against WordPress and checks the dedicated user's grants. It requires the MariaDB client. Credentials and database names are not returned.

Nontransactional DDL may partially apply. Successful client exit is EXECUTED_REQUIRES_READBACK, not proof of integrity. Verify table counts, staging identity, content and health before acceptance or retry. No automatic retries or backups. Existing archives must be independently mounted as private artifacts.
