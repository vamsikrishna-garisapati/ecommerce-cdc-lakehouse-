-- Pre-create Debezium publication for the seven MVP source tables only.
-- Coordinate with connector: publication.autocreate.mode=disabled
-- See INGESTION_PIPELINE.md §7.2 and DATABASE_DESIGN.md §8.1.
--
-- publish_generated_columns=stored is required because public.inventory uses
-- REPLICA IDENTITY FULL and includes STORED generated quantity_available.
-- Without it, PostgreSQL rejects inventory UPDATE/DELETE with:
--   Replica identity must not contain unpublished generated columns.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname = 'dbz_ecommerce_publication'
    ) THEN
        CREATE PUBLICATION dbz_ecommerce_publication
        FOR TABLE
            public.customers,
            public.sellers,
            public.products,
            public.orders,
            public.order_items,
            public.payments,
            public.inventory
        WITH (publish_generated_columns = stored);
    ELSE
        ALTER PUBLICATION dbz_ecommerce_publication
            SET (publish_generated_columns = stored);
    END IF;
END
$$;
