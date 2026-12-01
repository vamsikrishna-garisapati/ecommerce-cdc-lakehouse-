-- Operational indexes for foreign-key joins and common source lookups.
-- Canonical DDL from DATABASE_DESIGN.md §6.10.

CREATE INDEX idx_products_seller_id
    ON public.products (seller_id);

CREATE INDEX idx_orders_customer_ordered_at
    ON public.orders (customer_id, ordered_at DESC);

CREATE INDEX idx_orders_status_updated_at
    ON public.orders (order_status, updated_at DESC);

CREATE INDEX idx_order_items_product_id
    ON public.order_items (product_id);

CREATE INDEX idx_payments_order_created_at
    ON public.payments (order_id, created_at DESC);

CREATE INDEX idx_payments_status_updated_at
    ON public.payments (payment_status, updated_at DESC);
