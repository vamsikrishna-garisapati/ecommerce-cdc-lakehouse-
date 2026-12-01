-- Pre-create Debezium publication for the seven MVP source tables only.
-- Coordinate with connector: publication.autocreate.mode=disabled
-- See INGESTION_PIPELINE.md §7.2 and DATABASE_DESIGN.md §8.1.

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
            public.inventory;
    END IF;
END
$$;
