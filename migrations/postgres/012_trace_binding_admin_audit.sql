-- M15 pilot: revision-checked administrative commands and atomic audit evidence.
-- Apply after 011 using a controlled PostgreSQL superuser migration identity.
-- Runtime application roles remain NOLOGIN/minimum-privilege; this requirement
-- applies only to schema/role migration ownership and function owner transfer.
DO $migration_preflight$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_roles
        WHERE rolname = session_user
          AND rolsuper
    ) THEN
        RAISE EXCEPTION
            'migration 012 must be executed by a PostgreSQL superuser (session_user=%)',
            session_user
            USING ERRCODE = '42501';
    END IF;
END
$migration_preflight$;

BEGIN;

DO $roles$
DECLARE
    capability text;
BEGIN
    FOREACH capability IN ARRAY ARRAY[
        'llm_telemetry_trace_authz_admin',
        'llm_telemetry_trace_authz_mutator',
        'llm_telemetry_trace_authz_auditor'
    ] LOOP
        IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = capability) THEN
            IF EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles
                WHERE rolname = capability
                  AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR rolinherit)
            ) THEN
                RAISE EXCEPTION 'unsafe existing trace administration capability';
            END IF;
        ELSE
            EXECUTE pg_catalog.format(
                'CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT',
                capability
            );
        END IF;
    END LOOP;
    -- No login or other capability may assume the function owner role, and
    -- the owner itself must not acquire another role's privileges.
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles r ON r.oid = m.roleid OR r.oid = m.member
        WHERE r.rolname = 'llm_telemetry_trace_authz_mutator'
    ) THEN
        RAISE EXCEPTION 'unexpected trace mutator role membership';
    END IF;
END
$roles$;

CREATE TABLE public.trace_binding_audit (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_login NAME NOT NULL,
    action TEXT COLLATE "C" NOT NULL CHECK (action IN ('create', 'revoke', 'reassign')),
    reason_code TEXT COLLATE "C" NOT NULL CHECK (
        reason_code IN ('registration', 'membership_change', 'rotation', 'incident_response', 'decommission', 'correction')
    ),
    old_revision BIGINT REFERENCES public.trace_principal_bindings(revision),
    new_revision BIGINT REFERENCES public.trace_principal_bindings(revision),
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        (action = 'create' AND old_revision IS NULL AND new_revision IS NOT NULL)
        OR (action = 'revoke' AND old_revision IS NOT NULL AND new_revision IS NULL)
        OR (action = 'reassign' AND old_revision IS NOT NULL AND new_revision IS NOT NULL AND new_revision > old_revision)
    ),
    UNIQUE (old_revision),
    UNIQUE (new_revision)
);

REVOKE CREATE ON SCHEMA public FROM
    llm_telemetry_trace_authz_admin, llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;
GRANT USAGE ON SCHEMA public TO
    llm_telemetry_trace_authz_admin, llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;
REVOKE ALL ON TABLE public.trace_binding_audit, public.trace_principal_bindings,
    public.trace_active_bindings, public.usage_ledger, public.event_outbox
FROM PUBLIC, llm_telemetry_trace_authz_admin, llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;
REVOKE ALL ON TABLE public.trace_binding_audit FROM llm_telemetry_trace_authz_reader;
REVOKE ALL ON SEQUENCE public.trace_binding_audit_event_id_seq, public.trace_principal_bindings_revision_seq
FROM PUBLIC, llm_telemetry_trace_authz_reader, llm_telemetry_trace_authz_admin,
    llm_telemetry_trace_authz_mutator, llm_telemetry_trace_authz_auditor;

-- Only the NOLOGIN SECURITY DEFINER owner gets the narrow mutation capability.
GRANT SELECT ON TABLE public.trace_principal_bindings TO llm_telemetry_trace_authz_mutator;
GRANT INSERT (issuer, subject, principal_class, tenant_id, project_id),
    UPDATE (revoked_at) ON TABLE public.trace_principal_bindings TO llm_telemetry_trace_authz_mutator;
GRANT INSERT (actor_login, action, reason_code, old_revision, new_revision)
    ON TABLE public.trace_binding_audit TO llm_telemetry_trace_authz_mutator;
GRANT USAGE ON SEQUENCE public.trace_principal_bindings_revision_seq,
    public.trace_binding_audit_event_id_seq TO llm_telemetry_trace_authz_mutator;
GRANT SELECT ON TABLE public.trace_binding_audit TO llm_telemetry_trace_authz_auditor;

CREATE FUNCTION public.trace_admin_create_binding(
    p_issuer text, p_subject text, p_class text, p_tenant text, p_project text, p_reason text
)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
    new_rev bigint;
BEGIN
    IF NOT pg_catalog.pg_has_role(session_user, 'llm_telemetry_trace_authz_admin', 'USAGE') THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'trace administration denied';
    END IF;
    -- The edge still independently verifies exact issuer allowlisting and JWT.
    -- Reject obviously malformed values before catalog writes; never normalize.
    IF p_issuer IS NULL OR octet_length(p_issuer) NOT BETWEEN 9 AND 2048
        OR p_issuer COLLATE "C" !~ '^https://[!-~]+$'
        OR position('?' in p_issuer) > 0 OR position('#' in p_issuer) > 0
        OR position(chr(92) in p_issuer) > 0
        OR split_part(split_part(p_issuer, '://', 2), '/', 1) IN ('', '.')
        OR position('@' in split_part(split_part(p_issuer, '://', 2), '/', 1)) > 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid trace binding';
    END IF;
    INSERT INTO public.trace_principal_bindings (issuer, subject, principal_class, tenant_id, project_id)
        VALUES (p_issuer, p_subject, p_class, p_tenant, p_project) RETURNING revision INTO new_rev;
    INSERT INTO public.trace_binding_audit (actor_login, action, reason_code, new_revision)
        VALUES (session_user, 'create', p_reason, new_rev);
    RETURN new_rev;
EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'conflicting trace binding';
    WHEN check_violation OR not_null_violation THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid trace binding or reason';
END
$function$;

CREATE FUNCTION public.trace_admin_revoke_binding(p_revision bigint, p_reason text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
BEGIN
    IF NOT pg_catalog.pg_has_role(session_user, 'llm_telemetry_trace_authz_admin', 'USAGE') THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'trace administration denied';
    END IF;
    UPDATE public.trace_principal_bindings
        SET revoked_at = greatest(clock_timestamp(), created_at)
        WHERE revision = p_revision AND revoked_at IS NULL;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = '40001', MESSAGE = 'trace binding revision is not active';
    END IF;
    INSERT INTO public.trace_binding_audit (actor_login, action, reason_code, old_revision)
        VALUES (session_user, 'revoke', p_reason, p_revision);
EXCEPTION
    WHEN check_violation OR not_null_violation THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid trace binding or reason';
END
$function$;

CREATE FUNCTION public.trace_admin_reassign_binding(
    p_revision bigint, p_tenant text, p_project text, p_reason text
)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
    old_binding public.trace_principal_bindings%ROWTYPE;
    new_rev bigint;
BEGIN
    IF NOT pg_catalog.pg_has_role(session_user, 'llm_telemetry_trace_authz_admin', 'USAGE') THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'trace administration denied';
    END IF;
    -- Conditional UPDATE serializes concurrent mutations of this revision.
    -- Any subsequent failure rolls back the revocation as well as the audit.
    UPDATE public.trace_principal_bindings
        SET revoked_at = greatest(clock_timestamp(), created_at)
        WHERE revision = p_revision AND revoked_at IS NULL
        RETURNING * INTO old_binding;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = '40001', MESSAGE = 'trace binding revision is not active';
    END IF;
    IF old_binding.tenant_id = p_tenant AND old_binding.project_id = p_project THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'trace scope unchanged';
    END IF;
    INSERT INTO public.trace_principal_bindings (issuer, subject, principal_class, tenant_id, project_id)
        VALUES (old_binding.issuer, old_binding.subject, old_binding.principal_class, p_tenant, p_project)
        RETURNING revision INTO new_rev;
    INSERT INTO public.trace_binding_audit (actor_login, action, reason_code, old_revision, new_revision)
        VALUES (session_user, 'reassign', p_reason, p_revision, new_rev);
    RETURN new_rev;
EXCEPTION
    WHEN unique_violation THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'conflicting trace binding';
    WHEN check_violation OR not_null_violation THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid trace binding or reason';
END
$function$;

ALTER FUNCTION public.trace_admin_create_binding(text,text,text,text,text,text) OWNER TO llm_telemetry_trace_authz_mutator;
ALTER FUNCTION public.trace_admin_revoke_binding(bigint,text) OWNER TO llm_telemetry_trace_authz_mutator;
ALTER FUNCTION public.trace_admin_reassign_binding(bigint,text,text,text) OWNER TO llm_telemetry_trace_authz_mutator;

REVOKE ALL ON FUNCTION public.trace_admin_create_binding(text,text,text,text,text,text),
    public.trace_admin_revoke_binding(bigint,text),
    public.trace_admin_reassign_binding(bigint,text,text,text)
FROM PUBLIC, llm_telemetry_trace_authz_reader, llm_telemetry_trace_authz_auditor;
GRANT EXECUTE ON FUNCTION public.trace_admin_create_binding(text,text,text,text,text,text),
    public.trace_admin_revoke_binding(bigint,text),
    public.trace_admin_reassign_binding(bigint,text,text,text)
TO llm_telemetry_trace_authz_admin;

COMMIT;
