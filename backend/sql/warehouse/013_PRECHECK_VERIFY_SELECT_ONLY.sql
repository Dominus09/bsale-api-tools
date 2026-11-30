-- SELECT ONLY. Antes/después de 013.
SELECT current_database() AS database_name;
SELECT r.id AS revision_id,r.row_version,r.status,
       count(*) FILTER(WHERE le.element_type_snap='position') AS positions,
       max(le.element_type_snap) FILTER(WHERE le.code_snap='BL01A') AS bl01a,
       max(le.physical_element_id) FILTER(WHERE le.code_snap='BL01A') AS bl01a_id,
       max(le.element_type_snap) FILTER(WHERE le.code_snap='BL01E') AS bl01e,
       max(le.element_type_snap) FILTER(WHERE le.code_snap='BL-SENS') AS sensors
FROM warehouse.facilities f JOIN warehouse.floors fl ON fl.facility_id=f.id
JOIN warehouse.layout_revisions r ON r.floor_id=fl.id
JOIN warehouse.layout_elements le ON le.revision_id=r.id
WHERE f.company_id=3 AND f.code='BL' AND fl.code='PISO1' AND r.status IN('draft','published')
GROUP BY r.id,r.row_version,r.status;
