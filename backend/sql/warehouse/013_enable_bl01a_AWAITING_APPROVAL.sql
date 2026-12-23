-- AWAITING_APPROVAL. Habilita BL01A como posición prevista en el borrador BL.
-- Guardar y cerrar editor/planificador antes de ejecutar.
-- No autoriza apilamiento, ocupación física ni interferir con sensores o acceso.
-- Conserva ID, geometría, observaciones históricas y conteos.
BEGIN;
SET LOCAL lock_timeout='5s';
DO $migration$
DECLARE
    fac bigint; fl bigint; rev bigint; ver integer; pos bigint; plans integer;
    actor text := 'fix:warehouse_013_enable_bl01a';
BEGIN
    IF current_database() <> 'analytics' AND NOT (
        left(current_database(),length('warehouse_pallets_test'))='warehouse_pallets_test'
        AND COALESCE(current_setting('warehouse.pallets_lab',true),'off')='on'
    ) THEN
        RAISE EXCEPTION 'Destino no autorizado para warehouse 013: %',current_database();
    END IF;
    IF to_regclass('warehouse.storage_plans') IS NULL OR to_regclass('warehouse.pallets') IS NULL THEN
        RAISE EXCEPTION 'Faltan migraciones 008/010.';
    END IF;
    SELECT f.id,p.id INTO STRICT fac,fl
    FROM warehouse.facilities f JOIN warehouse.floors p ON p.facility_id=f.id
    WHERE f.company_id=3 AND f.code='BL' AND f.status='active'
      AND p.code='PISO1' AND p.status='active';
    SELECT id,row_version INTO STRICT rev,ver FROM warehouse.layout_revisions
    WHERE floor_id=fl AND status='draft' FOR UPDATE;
    IF EXISTS(SELECT 1 FROM warehouse.layout_audit WHERE floor_id=fl AND action='bl_enable_position_013') THEN
        RAISE NOTICE '013 ya aplicada; no se modifican ediciones posteriores.';
        RETURN;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM warehouse.layout_audit WHERE floor_id=fl AND action='bl_short_codes_012') THEN
        RAISE EXCEPTION 'Aplicar primero 012.';
    END IF;
    IF EXISTS(SELECT 1 FROM warehouse.layout_revisions WHERE floor_id=fl AND status='published') THEN
        RAISE EXCEPTION 'BL tiene plano publicado; revisar manualmente.';
    END IF;
    SELECT pe.id INTO STRICT pos
    FROM warehouse.physical_elements pe JOIN warehouse.layout_elements le
      ON le.physical_element_id=pe.id AND le.revision_id=rev
    WHERE pe.facility_id=fac AND pe.floor_id=fl AND pe.status='active'
      AND pe.code='BL01A' AND le.code_snap=pe.code
      AND pe.element_type='unusable' AND le.element_type_snap='unusable'
      AND pe.name='Espacio muerto' AND le.name_snap=pe.name
      AND le.parent_physical_id_snap=pe.parent_id
      AND pe.meta_json->>'global_row'='1' AND pe.meta_json->>'depth_index'='1'
      AND NOT ((pe.meta_json||le.physical_meta_snap||le.constraints_json||le.meta_json)
              @> '{"not_storage":true}'::jsonb)
      AND NOT ((pe.meta_json||le.physical_meta_snap||le.constraints_json||le.meta_json)
              @> '{"storage_forbidden_assumed":true}'::jsonb);
    CREATE TEMP TABLE bl_013_existing_positions ON COMMIT DROP AS
    SELECT pe.id FROM warehouse.physical_elements pe JOIN warehouse.layout_elements le
      ON le.physical_element_id=pe.id AND le.revision_id=rev
    WHERE pe.facility_id=fac AND pe.floor_id=fl AND pe.status='active'
      AND pe.element_type='position' AND le.element_type_snap='position';
    UPDATE warehouse.physical_elements
    SET element_type='position',name='BL01A',updated_at=now(),updated_by=actor
    WHERE id=pos;
    UPDATE warehouse.layout_elements
    SET element_type_snap='position',name_snap='BL01A',
        validation_status='pending_validation',
        observations='Destino previsto; verificar que no interfiera con sensores, acceso ni maniobras antes de ocupar. No autoriza apilamiento.',
        updated_at=now()
    WHERE revision_id=rev AND physical_element_id=pos;
    UPDATE warehouse.layout_revisions
    SET row_version=ver+1,updated_at=now(),updated_by=actor
    WHERE id=rev AND row_version=ver;
    IF NOT FOUND THEN RAISE EXCEPTION 'Conflicto de versión BL'; END IF;
    -- Rebase únicamente referencias vigentes a posiciones previamente utilizables.
    UPDATE warehouse.storage_plans sp
    SET document=jsonb_set(sp.document,'{slots}',(
        SELECT jsonb_agg(CASE WHEN (s->>'floor_id')::bigint=fl
              AND (s->>'revision_id')::bigint=rev AND (s->>'revision_version')::integer=ver
              AND EXISTS(SELECT 1 FROM bl_013_existing_positions p WHERE p.id=(s->>'position_id')::bigint)
            THEN jsonb_set(s,'{revision_version}',to_jsonb(ver+1),false)
            ELSE s END ORDER BY ord)
        FROM jsonb_array_elements(sp.document->'slots') WITH ORDINALITY AS sl(s,ord)
    ),false),row_version=sp.row_version+1,updated_at=now(),updated_by=actor
    WHERE sp.company_id=3 AND EXISTS(
        SELECT 1 FROM jsonb_array_elements(sp.document->'slots') AS sl(s)
        JOIN bl_013_existing_positions p ON p.id=(s->>'position_id')::bigint
        WHERE (s->>'floor_id')::bigint=fl AND (s->>'revision_id')::bigint=rev
          AND (s->>'revision_version')::integer=ver
    );
    GET DIAGNOSTICS plans=ROW_COUNT;
    INSERT INTO warehouse.layout_audit(revision_id,facility_id,floor_id,physical_element_id,action,actor_label,detail_json)
    VALUES(rev,fac,fl,pos,'bl_enable_position_013',actor,
           jsonb_build_object('code','BL01A','before_type','unusable','after_type','position',
              'before_version',ver,'after_version',ver+1,'plans_rebased',plans,'provisional',true));
    RAISE NOTICE 'BL01A habilitada como destino previsto. Revisión % -> %. Escenarios actualizados: %.',ver,ver+1,plans;
END $migration$;
COMMIT;
