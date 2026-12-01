-- Inventory needs before-images for stock-delta derivation from CDC updates.
-- Canonical requirement from DATABASE_DESIGN.md §6.8.

ALTER TABLE public.inventory REPLICA IDENTITY FULL;
