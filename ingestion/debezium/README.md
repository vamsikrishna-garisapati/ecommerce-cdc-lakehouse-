# Debezium PostgreSQL connector (M1)

Pinned versions:

| Component | Version |
|---|---|
| Kafka Connect | 4.3.1 |
| Debezium PostgreSQL connector | 3.7.1.Final |
| Connect JVM | Eclipse Temurin 23 |
| Plugin | `pgoutput` |

`postgres-connector.template.json` is the version-controlled connector contract. Secrets are injected at registration time by `scripts/register_connector.sh` — never commit filled credentials.

Topics produced with `topic.prefix=ecommerce`:

- `ecommerce.public.customers`
- `ecommerce.public.sellers`
- `ecommerce.public.products`
- `ecommerce.public.orders`
- `ecommerce.public.order_items`
- `ecommerce.public.payments`
- `ecommerce.public.inventory`

Publication `dbz_ecommerce_publication` is pre-created (seven business tables only) with `publish_generated_columns = stored` so inventory `REPLICA IDENTITY FULL` can include STORED `quantity_available`. `publication.autocreate.mode=disabled` prevents conflicting auto-creation.
