-- tapdb-allow-schema: tapdb_issuance_profile
ALTER TABLE tapdb_issuance_profile ADD COLUMN IF NOT EXISTS role_prefixes JSONB
    CONSTRAINT tapdb_issuance_role_prefixes_check CHECK (
        role_prefixes IS NULL OR (jsonb_typeof(role_prefixes) = 'object'
          AND role_prefixes ?& ARRAY['generic', 'template', 'lineage', 'instances']));

-- tapdb-include: ../allocator_functions.sql
