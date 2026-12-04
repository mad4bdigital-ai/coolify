# Scoped Staging database operations

The Registry exposes remote_wpcli (core_version, template_meta_sha256) and remote_database_write (exact Elementor library postmeta compare-and-set). These operations do not accept caller-supplied SQL, PHP, paths or database names. Production is not a write scope.

Write is disabled unless the infrastructure owner independently enrolls an exact job through the existing trusted registry configuration, after confirming native SQL authorization and database isolation. A valid staging_sql_job has site_uuid, post_id, database_name_sha256, expected_sha256, replacement_sha256. The job is not returned by public inventory. No live enrollment is made by this change. The operator must verify that DB credentials are scoped to the intended Staging database; a distinct DB name alone is not full credential isolation.

Use remote_wpcli template_meta_sha256 for the current raw stored _elementor_data digest. The replacement is UTF-8 Elementor JSON array, maximum 1 MiB, passed as base64 and bound to the owner-approved SHA-256. A verified replay does not write. Timeout, uncertain readback or transport failure after dispatch is OUTCOME_UNKNOWN; read back before retrying. This operation updates one meta value, not an entire database import, and does not regenerate Elementor CSS. Use the existing site-specific cache regeneration procedure after verification.
