# multi-tenant-saas-events

An immutable, multi-tenant usage-events store: events arrive from Kafka, land in Postgres once, and tenants read their own usage through a FastAPI read API.
