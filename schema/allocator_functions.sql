-- tapdb-managed-allocator-functions:start
-- Profiles are explicitly installed by the native operator bootstrap. Prefix
-- projection never changes template type or the session's producer attribution.
CREATE OR REPLACE FUNCTION tapdb_resolve_issuance_prefix(declared_prefix TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE
    profile RECORD;
BEGIN
    EXECUTE pg_catalog.format(
        'SELECT version, mode, prefix, template_prefix FROM %I.tapdb_issuance_profile '
        'WHERE domain_code = $1 AND issuer_app_code = $2', pg_catalog.current_schema()
    ) INTO profile USING tapdb_current_domain_code(), tapdb_current_owner_repo_name();
    IF profile.version IS NULL THEN
        RAISE EXCEPTION 'Missing explicit native issuance profile for domain %, owner %',
            tapdb_current_domain_code(), tapdb_current_owner_repo_name();
    END IF;
    IF profile.version <> 1 THEN
        RAISE EXCEPTION 'Unsupported native issuance profile version %', profile.version;
    END IF;
    IF profile.mode = 'canonical' AND profile.prefix IS NULL THEN
        IF profile.template_prefix IS NOT NULL THEN
            PERFORM tapdb_validate_meridian_prefix(profile.template_prefix);
        END IF;
        RETURN tapdb_validate_meridian_prefix(declared_prefix);
    ELSIF profile.mode = 'single_prefix' AND profile.prefix IS NOT NULL AND profile.template_prefix IS NULL THEN
        RETURN tapdb_validate_meridian_prefix(profile.prefix);
    ELSIF profile.mode = 'template_split' AND profile.prefix IS NOT NULL
          AND profile.template_prefix IS NOT NULL AND profile.template_prefix <> profile.prefix THEN
        PERFORM tapdb_validate_meridian_prefix(profile.template_prefix);
        RETURN tapdb_validate_meridian_prefix(profile.prefix);
    END IF;
    RAISE EXCEPTION 'Malformed explicit native issuance profile';
END;
$$;

CREATE OR REPLACE FUNCTION tapdb_require_instance_prefix(declared_prefix TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE AS $$
DECLARE
    normalized TEXT := tapdb_validate_meridian_prefix(declared_prefix);
    effective TEXT;
BEGIN
    effective := tapdb_resolve_issuance_prefix(normalized);
    IF normalized IS DISTINCT FROM effective THEN
        RAISE EXCEPTION 'Declared prefix % conflicts with explicit issuance prefix %',
            normalized, effective;
    END IF;
    RETURN effective;
END;
$$;

-- The issuer chooses these routes at provisioning. An instance supplies only
-- its normal properties. Its native template determines which route can apply.
CREATE OR REPLACE FUNCTION tapdb_role_instance_prefix(template_category TEXT, template_type TEXT, template_subtype TEXT, object_properties JSONB, roles JSONB)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    rules JSONB := roles->'instances';
    selected JSONB;
    token TEXT;
BEGIN
    selected := COALESCE(
        rules->(template_category || '/' || template_type || '/' || template_subtype),
        rules->(template_category || '/' || template_type), rules->template_category
    );
    IF selected IS NULL THEN
        token := roles->>'generic';
    ELSIF pg_catalog.jsonb_typeof(selected) = 'string' THEN
        token := selected #>> '{}';
    ELSE
        token := (selected->'values')->>(object_properties->>(selected->>'property'));
        IF token IS NULL THEN
            RAISE EXCEPTION 'Instance requires a defined allocation property % for %/%/%',
                selected->>'property', template_category, template_type, template_subtype;
        END IF;
    END IF;
    IF token IS NULL THEN
        RAISE EXCEPTION 'The configured role does not declare an allocation prefix';
    END IF;
    RETURN tapdb_validate_meridian_prefix(token);
END;
$$;

-- Resolve configured EUID prefix for TapDB-owned identity tables.
CREATE OR REPLACE FUNCTION tapdb_get_identity_prefix(entity_name TEXT)
RETURNS TEXT LANGUAGE plpgsql STABLE STRICT AS $$
DECLARE
    prefix TEXT;
    dc TEXT;
    owner_repo_name TEXT;
    profile RECORD;
    expected TEXT;
BEGIN
    dc := tapdb_current_domain_code();
    owner_repo_name := tapdb_current_owner_repo_name();

    EXECUTE pg_catalog.format(
        'SELECT p.prefix FROM %I.tapdb_identity_prefix_config p '
        'WHERE p.entity = $1 AND p.domain_code = $2 AND p.issuer_app_code = $3',
        pg_catalog.current_schema()
    ) INTO prefix USING entity_name, dc, owner_repo_name;

    IF prefix IS NULL THEN
        RAISE EXCEPTION
            'Missing EUID prefix configuration for entity "%" (domain=%, owner_repo=%) in tapdb_identity_prefix_config',
            entity_name, dc, owner_repo_name;
    END IF;

    -- Validate the complete profile through the instance resolver first. Only
    -- the template's own identity may use the separate template allocator.
    expected := tapdb_resolve_issuance_prefix(prefix);
    EXECUTE pg_catalog.format(
        'SELECT mode, template_prefix, pg_catalog.to_jsonb(p)->''role_prefixes'' AS roles FROM %I.tapdb_issuance_profile p '
        'WHERE domain_code = $1 AND issuer_app_code = $2', pg_catalog.current_schema()
    ) INTO profile USING dc, owner_repo_name;
    IF profile.roles IS NOT NULL AND profile.roles <> 'null'::jsonb THEN
        expected := tapdb_validate_meridian_prefix(profile.roles->>
            CASE entity_name WHEN 'generic_template' THEN 'template'
                             WHEN 'generic_instance_lineage' THEN 'lineage' ELSE 'generic' END);
    ELSIF entity_name = 'generic_template' AND profile.template_prefix IS NOT NULL THEN
        expected := tapdb_validate_meridian_prefix(profile.template_prefix);
    END IF;
    prefix := tapdb_validate_meridian_prefix(prefix);
    IF prefix IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'Identity entity % prefix % conflicts with explicit issuance prefix %',
            entity_name, prefix, expected;
    END IF;
    IF prefix IN ('GX', 'TGX') THEN
        RAISE EXCEPTION
            'Identity entity "%" is configured with unresolved/reserved prefix "%"',
            entity_name,
            prefix;
    END IF;

    RETURN prefix;
END;
$$;

-- EUID auto-generation for generic_template (Meridian-conformant)
CREATE OR REPLACE FUNCTION set_generic_template_euid()
RETURNS TRIGGER AS $$
DECLARE
    prefix TEXT;
    dc TEXT;
    seq_val BIGINT;
    seq_name TEXT;
    template_allocator TEXT;
    roles_active BOOLEAN;
BEGIN
    -- Populate domain_code and issuer_app_code from session context
    NEW.domain_code := tapdb_current_domain_code();
    NEW.issuer_app_code := tapdb_current_owner_repo_name();
    NEW.instance_prefix := tapdb_require_instance_prefix(NEW.instance_prefix);

    IF NEW.euid IS NULL OR NEW.euid = '' THEN
        prefix := tapdb_get_identity_prefix('generic_template');
        seq_name := pg_catalog.format(
            '%I.%I', TG_TABLE_SCHEMA, pg_catalog.lower(prefix) || '_instance_seq'
        );
        BEGIN
            seq_val := pg_catalog.nextval(seq_name::pg_catalog.regclass);
        EXCEPTION WHEN undefined_table OR undefined_object THEN
            RAISE EXCEPTION
                'Missing EUID sequence % for prefix %. Create and initialize it before inserting rows.',
                seq_name, prefix;
        END;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
        NEW.euid := meridian_generate_euid(prefix, seq_val);
    ELSE
        prefix := COALESCE(NEW.euid_prefix, meridian_euid_prefix(NEW.euid));
        seq_val := COALESCE(NEW.euid_seq, meridian_euid_seq_from_euid(NEW.euid));
        dc := meridian_euid_domain_code(NEW.euid);
        EXECUTE pg_catalog.format(
            'SELECT COALESCE(pg_catalog.to_jsonb(p)#>>''{role_prefixes,template}'', template_prefix), '
            '(pg_catalog.to_jsonb(p)->>''role_prefixes'') IS NOT NULL FROM %I.tapdb_issuance_profile p '
            'WHERE domain_code = $1 AND issuer_app_code = $2', TG_TABLE_SCHEMA
        ) INTO template_allocator, roles_active USING NEW.domain_code, NEW.issuer_app_code;
        IF template_allocator IS NOT NULL THEN
            prefix := tapdb_validate_meridian_prefix(prefix);
            IF prefix IS DISTINCT FROM tapdb_get_identity_prefix('generic_template') OR (roles_active AND dc IS DISTINCT FROM NEW.domain_code) THEN
                RAISE EXCEPTION 'Provided template EUID prefix conflicts with explicit template issuance prefix';
            END IF;
        ELSE
            prefix := tapdb_require_instance_prefix(prefix);
        END IF;
        IF meridian_euid_matches(NEW.euid, prefix, seq_val, dc) IS NOT TRUE THEN
            RAISE EXCEPTION 'Provided EUID does not match provided/generated prefix+seq: %', NEW.euid;
        END IF;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- EUID auto-generation for generic_instance (Meridian-conformant)
CREATE OR REPLACE FUNCTION set_generic_instance_euid()
RETURNS TRIGGER AS $$
DECLARE
    prefix TEXT;
    dc TEXT;
    seq_val BIGINT;
    seq_name TEXT;
    is_reference BOOLEAN;
    reference_prefix TEXT;
    roles JSONB;
    template_type RECORD;
BEGIN
    -- Populate domain_code and issuer_app_code from session context
    NEW.domain_code := tapdb_current_domain_code();
    NEW.issuer_app_code := tapdb_current_owner_repo_name();

    EXECUTE pg_catalog.format(
        'SELECT pg_catalog.to_jsonb(p)->''role_prefixes'' FROM %I.tapdb_issuance_profile p '
        'WHERE domain_code = $1 AND issuer_app_code = $2', TG_TABLE_SCHEMA
    ) INTO roles USING NEW.domain_code, NEW.issuer_app_code;
    IF roles IS NOT NULL AND roles <> 'null'::jsonb THEN
        EXECUTE pg_catalog.format(
            'SELECT t.category, t.type, t.subtype FROM %I.generic_template t '
            'WHERE t.uid = $1 AND t.domain_code = $2 AND t.issuer_app_code = $3 AND t.is_deleted IS FALSE',
            TG_TABLE_SCHEMA
        ) INTO template_type USING NEW.template_uid, NEW.domain_code, NEW.issuer_app_code;
        IF template_type.category IS NULL THEN
            RAISE EXCEPTION 'A live, issuer-owned template is required for scoped instance allocation';
        END IF;
        prefix := tapdb_role_instance_prefix(template_type.category, template_type.type, template_type.subtype,
                                            NEW.json_addl->'properties', roles);
    END IF;

    IF (NEW.euid IS NULL OR NEW.euid = '') AND prefix IS NULL THEN
        EXECUTE pg_catalog.format(
            'SELECT t.instance_prefix, (t.instance_prefix = ''XRF'' AND t.category = ''reference'' '
            'AND t.type = ''external_identifier'' AND (t.subtype, t.version) IN '
            '((''tapdb_object'', ''2.0''), (''opaque'', ''1.0''))) FROM %I.generic_template t '
            'WHERE t.uid = $1 AND t.domain_code = $2 AND t.issuer_app_code = $3 '
            'AND t.is_deleted IS FALSE',
            TG_TABLE_SCHEMA
        ) INTO prefix, is_reference USING NEW.template_uid, NEW.domain_code, NEW.issuer_app_code;

        IF prefix IS NULL THEN
            RAISE EXCEPTION
                'Missing template instance_prefix for generic_instance template_uid % (domain=%, owner_repo=%)',
                NEW.template_uid, NEW.domain_code, NEW.issuer_app_code;
        END IF;

        prefix := tapdb_require_instance_prefix(prefix);
        IF is_reference THEN
            EXECUTE pg_catalog.format(
                'SELECT p.external_reference_prefix FROM %I.tapdb_issuance_profile p '
                'WHERE p.mode = ''canonical'' AND p.domain_code = $1 AND p.issuer_app_code = $2',
                TG_TABLE_SCHEMA
            ) INTO reference_prefix USING NEW.domain_code, NEW.issuer_app_code;
            IF reference_prefix IS NOT NULL THEN
                prefix := tapdb_validate_meridian_prefix(reference_prefix);
            END IF;
        END IF;
    END IF;
    IF NEW.euid IS NULL OR NEW.euid = '' THEN
        seq_name := pg_catalog.format(
            '%I.%I', TG_TABLE_SCHEMA, pg_catalog.lower(prefix) || '_instance_seq'
        );

        BEGIN
            seq_val := pg_catalog.nextval(seq_name::pg_catalog.regclass);
        EXCEPTION WHEN undefined_table OR undefined_object THEN
            RAISE EXCEPTION
                'Missing EUID sequence % for instance_prefix %. Create and initialize it before inserting instances.',
                seq_name, prefix;
        END;

        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
        NEW.euid := meridian_generate_euid(prefix, seq_val);
    ELSE
        IF prefix IS NOT NULL AND prefix IS DISTINCT FROM COALESCE(NEW.euid_prefix, meridian_euid_prefix(NEW.euid)) THEN
            RAISE EXCEPTION 'Provided instance EUID conflicts with the configured template allocation';
        END IF;
        IF prefix IS NULL THEN
            prefix := tapdb_require_instance_prefix(COALESCE(NEW.euid_prefix, meridian_euid_prefix(NEW.euid)));
        END IF;
        seq_val := COALESCE(NEW.euid_seq, meridian_euid_seq_from_euid(NEW.euid));
        dc := meridian_euid_domain_code(NEW.euid);
        IF ((roles IS NOT NULL AND roles <> 'null'::jsonb) AND dc IS DISTINCT FROM NEW.domain_code)
            OR meridian_euid_matches(NEW.euid, prefix, seq_val, dc) IS NOT TRUE THEN
            RAISE EXCEPTION 'Provided EUID does not match provided/generated prefix+seq: %', NEW.euid;
        END IF;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- EUID auto-generation for generic_instance_lineage (Meridian-conformant)
CREATE OR REPLACE FUNCTION set_generic_instance_lineage_euid()
RETURNS TRIGGER AS $$
DECLARE
    prefix TEXT;
    dc TEXT;
    seq_val BIGINT;
    seq_name TEXT;
    roles_active BOOLEAN;
BEGIN
    -- Populate domain_code and issuer_app_code from session context
    NEW.domain_code := tapdb_current_domain_code();
    NEW.issuer_app_code := tapdb_current_owner_repo_name();

    IF NEW.euid IS NULL OR NEW.euid = '' THEN
        prefix := tapdb_get_identity_prefix('generic_instance_lineage');
        seq_name := pg_catalog.format(
            '%I.%I', TG_TABLE_SCHEMA, pg_catalog.lower(prefix) || '_instance_seq'
        );
        BEGIN
            seq_val := pg_catalog.nextval(seq_name::pg_catalog.regclass);
        EXCEPTION WHEN undefined_table OR undefined_object THEN
            RAISE EXCEPTION
                'Missing EUID sequence % for prefix %. Create and initialize it before inserting rows.',
                seq_name, prefix;
        END;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
        NEW.euid := meridian_generate_euid(prefix, seq_val);
    ELSE
        prefix := COALESCE(NEW.euid_prefix, meridian_euid_prefix(NEW.euid));
        seq_val := COALESCE(NEW.euid_seq, meridian_euid_seq_from_euid(NEW.euid));
        dc := meridian_euid_domain_code(NEW.euid);
        EXECUTE pg_catalog.format(
            'SELECT (pg_catalog.to_jsonb(p)->>''role_prefixes'') IS NOT NULL FROM %I.tapdb_issuance_profile p '
            'WHERE domain_code=$1 AND issuer_app_code=$2', TG_TABLE_SCHEMA
        ) INTO roles_active USING NEW.domain_code, NEW.issuer_app_code;
        IF roles_active THEN
            IF prefix IS DISTINCT FROM tapdb_get_identity_prefix('generic_instance_lineage') OR dc IS DISTINCT FROM NEW.domain_code THEN
                RAISE EXCEPTION 'Provided EUID conflicts with the configured generic_instance_lineage allocation';
            END IF;
        ELSE
            prefix := tapdb_require_instance_prefix(prefix);
        END IF;
        IF meridian_euid_matches(NEW.euid, prefix, seq_val, dc) IS NOT TRUE THEN
            RAISE EXCEPTION 'Provided EUID does not match provided/generated prefix+seq: %', NEW.euid;
        END IF;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- EUID auto-generation for audit_log (config-driven prefix)
CREATE OR REPLACE FUNCTION set_audit_log_euid()
RETURNS TRIGGER AS $$
DECLARE
    prefix TEXT;
    dc TEXT;
    seq_val BIGINT;
    seq_name TEXT;
    roles_active BOOLEAN;
BEGIN
    -- Populate domain_code and issuer_app_code from session context
    NEW.domain_code := tapdb_current_domain_code();
    NEW.issuer_app_code := tapdb_current_owner_repo_name();

    IF NEW.euid IS NULL OR NEW.euid = '' THEN
        prefix := tapdb_get_identity_prefix('audit_log');
        seq_name := pg_catalog.format(
            '%I.%I', TG_TABLE_SCHEMA, pg_catalog.lower(prefix) || '_instance_seq'
        );
        BEGIN
            seq_val := pg_catalog.nextval(seq_name::pg_catalog.regclass);
        EXCEPTION WHEN undefined_table OR undefined_object THEN
            RAISE EXCEPTION
                'Missing EUID sequence % for prefix %. Create and initialize it before inserting rows.',
                seq_name, prefix;
        END;

        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
        NEW.euid := meridian_generate_euid(prefix, seq_val);
    ELSE
        prefix := COALESCE(NEW.euid_prefix, meridian_euid_prefix(NEW.euid));
        seq_val := COALESCE(NEW.euid_seq, meridian_euid_seq_from_euid(NEW.euid));
        dc := meridian_euid_domain_code(NEW.euid);
        EXECUTE pg_catalog.format(
            'SELECT (pg_catalog.to_jsonb(p)->>''role_prefixes'') IS NOT NULL FROM %I.tapdb_issuance_profile p '
            'WHERE domain_code=$1 AND issuer_app_code=$2', TG_TABLE_SCHEMA
        ) INTO roles_active USING NEW.domain_code, NEW.issuer_app_code;
        IF roles_active THEN
            IF prefix IS DISTINCT FROM tapdb_get_identity_prefix('audit_log') OR dc IS DISTINCT FROM NEW.domain_code THEN
                RAISE EXCEPTION 'Provided EUID conflicts with the configured audit_log allocation';
            END IF;
        ELSE
            prefix := tapdb_require_instance_prefix(prefix);
        END IF;
        IF meridian_euid_matches(NEW.euid, prefix, seq_val, dc) IS NOT TRUE THEN
            RAISE EXCEPTION 'Provided EUID does not match provided/generated prefix+seq: %', NEW.euid;
        END IF;
        NEW.euid_prefix := prefix;
        NEW.euid_seq := seq_val;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Keep control-table and helper resolution bound to the operator-owned schema.
-- Explicit relation qualification above also prevents a missing persistent
-- object from falling through to a temporary object with the same name.
DO $tapdb_pin_allocator_search_path$
DECLARE
    scope_schema TEXT := pg_catalog.current_schema();
    function_name TEXT;
BEGIN
    FOREACH function_name IN ARRAY ARRAY[
        'tapdb_resolve_issuance_prefix',
        'tapdb_role_instance_prefix',
        'tapdb_require_instance_prefix',
        'tapdb_get_identity_prefix',
        'set_generic_template_euid',
        'set_generic_instance_euid',
        'set_generic_instance_lineage_euid',
        'set_audit_log_euid'
    ] LOOP
        EXECUTE pg_catalog.format(
            'ALTER FUNCTION %I.%I(%s) SET search_path TO %I, pg_catalog, pg_temp',
            scope_schema,
            function_name,
            CASE WHEN function_name = 'tapdb_role_instance_prefix'
                 THEN 'pg_catalog.text, pg_catalog.text, pg_catalog.text, pg_catalog.jsonb, pg_catalog.jsonb'
                 WHEN function_name IN ('tapdb_get_identity_prefix', 'tapdb_resolve_issuance_prefix', 'tapdb_require_instance_prefix')
                 THEN 'pg_catalog.text' ELSE '' END,
            scope_schema
        );
    END LOOP;
END;
$tapdb_pin_allocator_search_path$;
-- tapdb-managed-allocator-functions:end
