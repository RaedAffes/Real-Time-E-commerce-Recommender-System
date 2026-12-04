-- LEGACY (PostgreSQL business schema) - replaced by Cassandra CQL.
-- Business data is now stored in Cassandra: see cassandra/init/001_keyspace_tables.cql
-- Superset metadata uses a dedicated Postgres container (superset-db), not business data.
SELECT 'Business schema migrated to Cassandra. See cassandra/init/001_keyspace_tables.cql' AS migration_note;
