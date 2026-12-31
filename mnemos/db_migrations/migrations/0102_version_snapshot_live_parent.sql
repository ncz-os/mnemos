-- New snapshots continue from undeleted history only.
CREATE OR REPLACE FUNCTION mnemos_version_snapshot() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
DECLARE
    _next_v          INTEGER;
    _by              TEXT;
    _branch          TEXT;
    _commit_hash     TEXT;
    _parent_version  UUID;
    _new_version_id  UUID;
BEGIN
    _by := NULLIF(current_setting('mnemos.current_user_id', TRUE), '');
    _branch := COALESCE(NULLIF(current_setting('mnemos.current_branch', TRUE), ''), 'main');

    IF TG_OP = 'INSERT' THEN
        -- Federated IDs can be withdrawn and later re-shared. History survives
        -- deletion, so the new incarnation extends it instead of colliding at v1.
        SELECT COALESCE(MAX(version_num), 0) + 1 INTO _next_v
          FROM memory_versions WHERE memory_id = NEW.id AND branch = _branch;
        SELECT id INTO _parent_version FROM memory_versions
         WHERE memory_id = NEW.id AND branch = _branch AND deleted_at IS NULL
           AND version_num IS NOT NULL
         ORDER BY version_num DESC NULLS LAST LIMIT 1;
        _commit_hash := encode(
            sha256(convert_to(NEW.id || '|' || _next_v::text || '|' || NEW.content || '|' || NOW()::text, 'UTF8')),
            'hex'
        );

        INSERT INTO memory_versions (
            memory_id, version_num, content, category, subcategory, metadata,
            verbatim_content, owner_id, namespace, permission_mode,
            source_model, source_provider, source_session, source_agent,
            snapshot_by, change_type, commit_hash, branch, parent_version_id
        ) VALUES (
            NEW.id, _next_v, NEW.content, NEW.category, NEW.subcategory, NEW.metadata,
            NEW.verbatim_content, NEW.owner_id, NEW.namespace, NEW.permission_mode,
            NEW.source_model, NEW.source_provider, NEW.source_session, NEW.source_agent,
            _by, 'create', _commit_hash, _branch, _parent_version
        ) RETURNING id INTO _new_version_id;

        INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
        VALUES (NEW.id, _branch, _new_version_id, _by)
        ON CONFLICT (memory_id, name) DO UPDATE
        SET head_version_id = EXCLUDED.head_version_id,
            deleted_at = CASE WHEN NEW.deleted_at IS NULL THEN NULL ELSE memory_branches.deleted_at END;

    ELSIF TG_OP = 'UPDATE' THEN
        IF OLD.content         IS DISTINCT FROM NEW.content
        OR OLD.category        IS DISTINCT FROM NEW.category
        OR OLD.subcategory     IS DISTINCT FROM NEW.subcategory
        OR OLD.metadata        IS DISTINCT FROM NEW.metadata
        OR OLD.verbatim_content IS DISTINCT FROM NEW.verbatim_content
        OR OLD.permission_mode IS DISTINCT FROM NEW.permission_mode
        OR OLD.namespace       IS DISTINCT FROM NEW.namespace
        OR OLD.owner_id        IS DISTINCT FROM NEW.owner_id
        THEN
            SELECT COALESCE(MAX(version_num), 0) + 1
            INTO   _next_v
            FROM   memory_versions
            WHERE  memory_id = NEW.id AND branch = _branch;

            -- The stored head when it names an undeleted version, else the
            -- newest undeleted one. Numbers stay taken by deleted versions.
            SELECT v.id INTO _parent_version
            FROM memory_branches b
            JOIN memory_versions v
              ON v.id = b.head_version_id AND v.memory_id = b.memory_id AND v.deleted_at IS NULL
            WHERE b.memory_id = NEW.id AND b.name = _branch AND b.deleted_at IS NULL;
            IF _parent_version IS NULL THEN
                SELECT id INTO _parent_version FROM memory_versions
                 WHERE memory_id = NEW.id AND branch = _branch AND deleted_at IS NULL
                   AND version_num IS NOT NULL
                 ORDER BY version_num DESC NULLS LAST LIMIT 1;
            END IF;

            _commit_hash := encode(
                sha256(convert_to(NEW.id || '|' || _next_v::text || '|' || NEW.content || '|' || NOW()::text, 'UTF8')),
                'hex'
            );

            INSERT INTO memory_versions (
                memory_id, version_num, content, category, subcategory, metadata,
                verbatim_content, owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                snapshot_by, change_type, commit_hash, branch, parent_version_id
            ) VALUES (
                NEW.id, _next_v,
                NEW.content, NEW.category, NEW.subcategory, NEW.metadata,
                NEW.verbatim_content, NEW.owner_id, NEW.namespace, NEW.permission_mode,
                NEW.source_model, NEW.source_provider, NEW.source_session, NEW.source_agent,
                _by, 'update', _commit_hash, _branch, _parent_version
            ) RETURNING id INTO _new_version_id;

            INSERT INTO memory_branches (memory_id, name, head_version_id, created_by, deleted_at)
            VALUES (NEW.id, _branch, _new_version_id, _by, NEW.deleted_at)
            ON CONFLICT (memory_id, name) DO UPDATE
            SET head_version_id = EXCLUDED.head_version_id,
                deleted_at = CASE WHEN NEW.deleted_at IS NULL THEN NULL ELSE memory_branches.deleted_at END;
        END IF;

    ELSIF TG_OP = 'DELETE' THEN
        SELECT COALESCE(MAX(version_num), 0) + 1
        INTO   _next_v
        FROM   memory_versions
        WHERE  memory_id = OLD.id AND branch = _branch;

        SELECT v.id INTO _parent_version
        FROM memory_branches b
        JOIN memory_versions v
          ON v.id = b.head_version_id AND v.memory_id = b.memory_id AND v.deleted_at IS NULL
        WHERE b.memory_id = OLD.id AND b.name = _branch AND b.deleted_at IS NULL;
        IF _parent_version IS NULL THEN
            SELECT id INTO _parent_version FROM memory_versions
             WHERE memory_id = OLD.id AND branch = _branch AND deleted_at IS NULL
               AND version_num IS NOT NULL
             ORDER BY version_num DESC NULLS LAST LIMIT 1;
        END IF;

        _commit_hash := encode(
            sha256(convert_to(OLD.id || '|' || _next_v::text || '|' || OLD.content || '|' || NOW()::text, 'UTF8')),
            'hex'
        );

        -- The group lookup trigger has no live row after deletion.
        INSERT INTO memory_versions (
            memory_id, version_num, content, category, subcategory, metadata,
            verbatim_content, owner_id, namespace, permission_mode, group_id,
            source_model, source_provider, source_session, source_agent,
            snapshot_by, change_type, commit_hash, branch, parent_version_id
        ) VALUES (
            OLD.id, _next_v,
            OLD.content, OLD.category, OLD.subcategory, OLD.metadata,
            OLD.verbatim_content, OLD.owner_id, OLD.namespace, OLD.permission_mode, OLD.group_id,
            OLD.source_model, OLD.source_provider, OLD.source_session, OLD.source_agent,
            _by, 'delete', _commit_hash, _branch, _parent_version
        );
    END IF;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    ELSE
        RETURN NEW;
    END IF;
END;
$$;
