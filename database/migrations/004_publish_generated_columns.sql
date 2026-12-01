-- inventory uses REPLICA IDENTITY FULL and has STORED generated column
-- quantity_available. PostgreSQL 15+ (and 18 defaults) reject UPDATE/DELETE when
-- a replica-identity generated column is unpublished.
-- See: https://www.postgresql.org/docs/18/logical-replication-gencols.html
-- Keep FULL (required for inventory before-images); publish stored generated cols.
-- Safe if publication does not exist yet (created later by ensure_cdc_prereqs).

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'dbz_ecommerce_publication'
    ) THEN
        EXECUTE $alter$
            ALTER PUBLICATION dbz_ecommerce_publication
            SET (publish_generated_columns = stored)
        $alter$;
    END IF;
END
$$;
