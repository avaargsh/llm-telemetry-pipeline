-- M15 Gate A: administrator-managed trace principal bindings.
-- This catalog is separate from M12 usage-query database-login bindings.
-- Apply after migrations 001-010. Migration/database owners remain trusted.
BEGIN;

DO $roles$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_roles
        WHERE rolname = 'llm_telemetry_trace_authz_reader'
    ) THEN
        CREATE ROLE llm_telemetry_trace_authz_reader
            NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
            NOREPLICATION NOBYPASSRLS;
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_roles
        WHERE rolname = 'llm_telemetry_trace_authz_reader'
          AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole
               OR rolreplication OR rolbypassrls)
    ) THEN
        RAISE EXCEPTION 'unsafe existing trace authorization reader role';
    END IF;
END
$roles$;

CREATE TABLE public.trace_principal_bindings (
    binding_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    issuer text COLLATE "C" NOT NULL
        CHECK (octet_length(issuer) BETWEEN 9 AND 512
               AND issuer ~ '^https://[^/@?#[:space:]]+(/[^?#[:space:]]*)?
    subject text COLLATE "C" NOT NULL
        CHECK (octet_length(subject) BETWEEN 1 AND 512
               AND subject = btrim(subject)
               AND subject !~ '[[:cntrl:]]'),
    principal_class text COLLATE "C" NOT NULL
        CHECK (principal_class IN ('workload', 'human')),
    tenant_id text COLLATE "C" NOT NULL
        CHECK (octet_length(tenant_id) BETWEEN 1 AND 256
               AND tenant_id = btrim(tenant_id)
               AND tenant_id !~ '[[:cntrl:]]'),
    project_id text COLLATE "C" NOT NULL
        CHECK (octet_length(project_id) BETWEEN 1 AND 256
               AND project_id = btrim(project_id)
               AND project_id !~ '[[:cntrl:]]'),
    state text COLLATE "C" NOT NULL DEFAULT 'active'
        CHECK (state IN ('active', 'revoked')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    change_reason text NOT NULL
        CHECK (octet_length(btrim(change_reason)) BETWEEN 1 AND 1024\n               AND change_reason !~ '[[:cntrl:]]'),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    revoked_at timestamptz,
    CHECK (
        (state = 'active' AND revoked_at IS NULL)
        OR (state = 'revoked' AND revoked_at IS NOT NULL)
    )
);

-- A workload principal maps to exactly one active scope. A human may hold
-- multiple project memberships; project_id must identify at most one active
-- tenant binding for the same issuer/subject pair.
CREATE UNIQUE INDEX trace_principal_workload_active_uq
    ON public.trace_principal_bindings (issuer, subject)
    WHERE principal_class = 'workload' AND state = 'active';

CREATE UNIQUE INDEX trace_principal_human_project_active_uq
    ON public.trace_principal_bindings (issuer, subject, project_id)
    WHERE principal_class = 'human' AND state = 'active';

CREATE INDEX trace_principal_binding_lookup_idx
    ON public.trace_principal_bindings
       (issuer, subject, principal_class, project_id)
    WHERE state = 'active';

CREATE TABLE public.trace_principal_binding_audit (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    binding_id uuid NOT NULL
        REFERENCES public.trace_principal_bindings(binding_id) ON DELETE RESTRICT\n        DEFERRABLE INITIALLY DEFERRED,
    revision bigint NOT NULL CHECK (revision > 0),
    event_type text COLLATE "C" NOT NULL
        CHECK (event_type IN ('bound', 'revoked')),
    issuer text COLLATE "C" NOT NULL,
    subject text COLLATE "C" NOT NULL,
    principal_class text COLLATE "C" NOT NULL
        CHECK (principal_class IN ('workload', 'human')),
    tenant_id text COLLATE "C" NOT NULL,
    project_id text COLLATE "C" NOT NULL,
    actor_role name NOT NULL DEFAULT session_user,
    reason text NOT NULL
        CHECK (octet_length(btrim(reason)) BETWEEN 1 AND 1024\n               AND reason !~ '[[:cntrl:]]'),
    occurred_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    UNIQUE (binding_id, revision)
);

CREATE FUNCTION public.reject_trace_principal_history_mutation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $function$
BEGIN
    RAISE EXCEPTION 'trace principal binding history is append-only'
        USING ERRCODE = '55000';
END;
$function$;

CREATE TRIGGER trace_principal_binding_audit_append_only
BEFORE UPDATE OR DELETE ON public.trace_principal_binding_audit
FOR EACH ROW
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_audit_no_truncate
BEFORE TRUNCATE ON public.trace_principal_binding_audit
FOR EACH STATEMENT
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_no_delete
BEFORE DELETE ON public.trace_principal_bindings
FOR EACH ROW
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_no_truncate
BEFORE TRUNCATE ON public.trace_principal_bindings
FOR EACH STATEMENT
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

-- Only first bind and active -> revoked are valid state transitions. Scope
-- identity is immutable; reassignment requires revocation plus a new row.
-- The trigger runs with the migration owner's rights solely to append audit.
CREATE FUNCTION public.audit_trace_principal_binding_change()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $function$
DECLARE
    action text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'active' OR NEW.revision <> 1 OR NEW.revoked_at IS NOT NULL THEN
            RAISE EXCEPTION 'trace principal binding must start active at revision 1'
                USING ERRCODE = '23514';
        END IF;
        NEW.updated_at := NEW.created_at;
        action := 'bound';
    ELSIF TG_OP = 'UPDATE' THEN
        IF ROW(NEW.binding_id, NEW.issuer, NEW.subject, NEW.principal_class,
               NEW.tenant_id, NEW.project_id, NEW.created_at)
           IS DISTINCT FROM
           ROW(OLD.binding_id, OLD.issuer, OLD.subject, OLD.principal_class,
               OLD.tenant_id, OLD.project_id, OLD.created_at) THEN
            RAISE EXCEPTION 'trace principal binding identity and scope are immutable'
                USING ERRCODE = '55000';
        END IF;
        IF OLD.state <> 'active' OR NEW.state <> 'revoked'
           OR NEW.revision <> OLD.revision + 1 THEN
            RAISE EXCEPTION 'invalid trace principal binding state transition'
                USING ERRCODE = '55000';
        END IF;
        NEW.revoked_at := statement_timestamp();
        NEW.updated_at := NEW.revoked_at;
        action := 'revoked';
    ELSE
        RAISE EXCEPTION 'unsupported trace principal binding operation'
            USING ERRCODE = '55000';
    END IF;

    INSERT INTO public.trace_principal_binding_audit (
        binding_id, revision, event_type, issuer, subject, principal_class,
        tenant_id, project_id, actor_role, reason, occurred_at
    ) VALUES (
        NEW.binding_id, NEW.revision, action, NEW.issuer, NEW.subject,
        NEW.principal_class, NEW.tenant_id, NEW.project_id,
        session_user, NEW.change_reason, statement_timestamp()
    );

    RETURN NEW;
END;
$function$;

CREATE TRIGGER trace_principal_binding_audit_change
BEFORE INSERT OR UPDATE ON public.trace_principal_bindings
FOR EACH ROW
EXECUTE FUNCTION public.audit_trace_principal_binding_change();

CREATE VIEW public.trace_principal_bindings_active
WITH (security_barrier = true) AS
SELECT issuer, subject, principal_class, tenant_id, project_id, revision
FROM public.trace_principal_bindings
WHERE state = 'active';

REVOKE ALL ON public.trace_principal_bindings,
              public.trace_principal_binding_audit
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON SEQUENCE public.trace_principal_binding_audit_event_id_seq
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON public.trace_principal_bindings_active
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON FUNCTION public.reject_trace_principal_history_mutation()
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON FUNCTION public.audit_trace_principal_binding_change()
FROM PUBLIC, llm_telemetry_trace_authz_reader;

GRANT USAGE ON SCHEMA public TO llm_telemetry_trace_authz_reader;
GRANT SELECT ON public.trace_principal_bindings_active
TO llm_telemetry_trace_authz_reader;

COMMENT ON TABLE public.trace_principal_bindings IS
    'M15 administrator-managed current OIDC principal-to-tenant/project bindings; not JWT verification';
COMMENT ON TABLE public.trace_principal_binding_audit IS
    'M15 append-only binding and revocation events; actor is the authenticated PostgreSQL session_user';
COMMENT ON VIEW public.trace_principal_bindings_active IS
    'M15 read-only active binding projection for the trace authorization resolver';

COMMIT;
),
    subject text COLLATE "C" NOT NULL
        CHECK (octet_length(subject) BETWEEN 1 AND 512
               AND subject = btrim(subject)
               AND subject !~ '[[:cntrl:]]'),
    principal_class text COLLATE "C" NOT NULL
        CHECK (principal_class IN ('workload', 'human')),
    tenant_id text COLLATE "C" NOT NULL
        CHECK (octet_length(tenant_id) BETWEEN 1 AND 256
               AND tenant_id = btrim(tenant_id)
               AND tenant_id !~ '[[:cntrl:]]'),
    project_id text COLLATE "C" NOT NULL
        CHECK (octet_length(project_id) BETWEEN 1 AND 256
               AND project_id = btrim(project_id)
               AND project_id !~ '[[:cntrl:]]'),
    state text COLLATE "C" NOT NULL DEFAULT 'active'
        CHECK (state IN ('active', 'revoked')),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    change_reason text NOT NULL
        CHECK (octet_length(btrim(change_reason)) BETWEEN 1 AND 1024),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    revoked_at timestamptz,
    CHECK (
        (state = 'active' AND revoked_at IS NULL)
        OR (state = 'revoked' AND revoked_at IS NOT NULL)
    )
);

-- A workload principal maps to exactly one active scope. A human may hold
-- multiple project memberships; project_id must identify at most one active
-- tenant binding for the same issuer/subject pair.
CREATE UNIQUE INDEX trace_principal_workload_active_uq
    ON public.trace_principal_bindings (issuer, subject)
    WHERE principal_class = 'workload' AND state = 'active';

CREATE UNIQUE INDEX trace_principal_human_project_active_uq
    ON public.trace_principal_bindings (issuer, subject, project_id)
    WHERE principal_class = 'human' AND state = 'active';

CREATE INDEX trace_principal_binding_lookup_idx
    ON public.trace_principal_bindings
       (issuer, subject, principal_class, project_id)
    WHERE state = 'active';

CREATE TABLE public.trace_principal_binding_audit (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    binding_id uuid NOT NULL
        REFERENCES public.trace_principal_bindings(binding_id) ON DELETE RESTRICT,
    revision bigint NOT NULL CHECK (revision > 0),
    event_type text COLLATE "C" NOT NULL
        CHECK (event_type IN ('bound', 'revoked')),
    issuer text COLLATE "C" NOT NULL,
    subject text COLLATE "C" NOT NULL,
    principal_class text COLLATE "C" NOT NULL
        CHECK (principal_class IN ('workload', 'human')),
    tenant_id text COLLATE "C" NOT NULL,
    project_id text COLLATE "C" NOT NULL,
    actor_role name NOT NULL DEFAULT session_user,
    reason text NOT NULL
        CHECK (octet_length(btrim(reason)) BETWEEN 1 AND 1024),
    occurred_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    UNIQUE (binding_id, revision)
);

CREATE FUNCTION public.reject_trace_principal_history_mutation()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $function$
BEGIN
    RAISE EXCEPTION 'trace principal binding history is append-only'
        USING ERRCODE = '55000';
END;
$function$;

CREATE TRIGGER trace_principal_binding_audit_append_only
BEFORE UPDATE OR DELETE ON public.trace_principal_binding_audit
FOR EACH ROW
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_audit_no_truncate
BEFORE TRUNCATE ON public.trace_principal_binding_audit
FOR EACH STATEMENT
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_no_delete
BEFORE DELETE ON public.trace_principal_bindings
FOR EACH ROW
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

CREATE TRIGGER trace_principal_binding_no_truncate
BEFORE TRUNCATE ON public.trace_principal_bindings
FOR EACH STATEMENT
EXECUTE FUNCTION public.reject_trace_principal_history_mutation();

-- Only first bind and active -> revoked are valid state transitions. Scope
-- identity is immutable; reassignment requires revocation plus a new row.
-- The trigger runs with the migration owner's rights solely to append audit.
CREATE FUNCTION public.audit_trace_principal_binding_change()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, public
AS $function$
DECLARE
    action text;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.state <> 'active' OR NEW.revision <> 1 OR NEW.revoked_at IS NOT NULL THEN
            RAISE EXCEPTION 'trace principal binding must start active at revision 1'
                USING ERRCODE = '23514';
        END IF;
        NEW.updated_at := NEW.created_at;
        action := 'bound';
    ELSIF TG_OP = 'UPDATE' THEN
        IF ROW(NEW.binding_id, NEW.issuer, NEW.subject, NEW.principal_class,
               NEW.tenant_id, NEW.project_id, NEW.created_at)
           IS DISTINCT FROM
           ROW(OLD.binding_id, OLD.issuer, OLD.subject, OLD.principal_class,
               OLD.tenant_id, OLD.project_id, OLD.created_at) THEN
            RAISE EXCEPTION 'trace principal binding identity and scope are immutable'
                USING ERRCODE = '55000';
        END IF;
        IF OLD.state <> 'active' OR NEW.state <> 'revoked'
           OR NEW.revision <> OLD.revision + 1 THEN
            RAISE EXCEPTION 'invalid trace principal binding state transition'
                USING ERRCODE = '55000';
        END IF;
        NEW.revoked_at := statement_timestamp();
        NEW.updated_at := NEW.revoked_at;
        action := 'revoked';
    ELSE
        RAISE EXCEPTION 'unsupported trace principal binding operation'
            USING ERRCODE = '55000';
    END IF;

    INSERT INTO public.trace_principal_binding_audit (
        binding_id, revision, event_type, issuer, subject, principal_class,
        tenant_id, project_id, actor_role, reason, occurred_at
    ) VALUES (
        NEW.binding_id, NEW.revision, action, NEW.issuer, NEW.subject,
        NEW.principal_class, NEW.tenant_id, NEW.project_id,
        session_user, NEW.change_reason, statement_timestamp()
    );

    RETURN NEW;
END;
$function$;

CREATE TRIGGER trace_principal_binding_audit_change
BEFORE INSERT OR UPDATE ON public.trace_principal_bindings
FOR EACH ROW
EXECUTE FUNCTION public.audit_trace_principal_binding_change();

CREATE VIEW public.trace_principal_bindings_active
WITH (security_barrier = true) AS
SELECT issuer, subject, principal_class, tenant_id, project_id, revision
FROM public.trace_principal_bindings
WHERE state = 'active';

REVOKE ALL ON public.trace_principal_bindings,
              public.trace_principal_binding_audit
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON public.trace_principal_bindings_active
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON FUNCTION public.reject_trace_principal_history_mutation()
FROM PUBLIC, llm_telemetry_trace_authz_reader;
REVOKE ALL ON FUNCTION public.audit_trace_principal_binding_change()
FROM PUBLIC, llm_telemetry_trace_authz_reader;

GRANT USAGE ON SCHEMA public TO llm_telemetry_trace_authz_reader;
GRANT SELECT ON public.trace_principal_bindings_active
TO llm_telemetry_trace_authz_reader;

COMMENT ON TABLE public.trace_principal_bindings IS
    'M15 administrator-managed current OIDC principal-to-tenant/project bindings; not JWT verification';
COMMENT ON TABLE public.trace_principal_binding_audit IS
    'M15 append-only binding and revocation events; actor is the authenticated PostgreSQL session_user';
COMMENT ON VIEW public.trace_principal_bindings_active IS
    'M15 read-only active binding projection for the trace authorization resolver';

COMMIT;
