# Ventas Bsale: reconstrucción desde fuente, fase 0 — BC

## Alcance y decisiones
Piloto explícito empresa 3 / oficina 1 / tipos activos 1, 6, 9 (boleta, factura, nota de crédito).
Cargar desde 2026-01-01 hasta el día de corte, después ampliar a 2025 y a todas las oficinas/empresas.
El motor futuro debe ser parametrizable por empresa/oficina/rol documental validado; no reutilizar IDs de tipo entre empresas.
No borrar, truncar ni reemplazar tablas operativas, crons, OC 33 o consumidores existentes. No reconstruir desde Excel/legacy como fuente.
Los datos nuevos vendrán de la API a RAW; legacy sirve para comparar, no para certificar. PWA y compras leerán una capa analítica validada.

## Fase 0: inventario read-only
1. En pgAdmin analytics, ejecutar backend/sql/diagnostics/bsale_sales_baseline_2026_READ_ONLY.sql. Cobertura mensual, estados,
   montos documentales por tipo (NO ventas netas), ausencia de líneas, versión RAW y último éxito.
2. Tras QA y disponibilidad de esta versión en un runtime autorizado con los secretos existentes:
   `timeout 15m python -m backend.jobs.audit_bsale_sales --day 2026-11-30`
   Un día cerrado, GET solamente, oficina/tipo/día/estado, paginación estricta, duplicados rechazados, conteo y sets de IDs,
   diferencias de cliente/estado/monto, cobertura RAW de detalles local. Ejecutar otra vez en una ventana estable si hay drift.
   Salida JSON por tipo; no payload, token, URL de documentos, nombres de clientes ni datos sensibles. Salida 2 significa diferencias,
   1 auditoría incompleta. Incluso salida 0 NO acredita completitud de detalles contra API.
   Límite local conservador 1 request/s, sin concurrencia; no es un limitador compartido entre procesos Coolify.
   Si 429 persistente, detener; no ejecutar varios audits/backfills simultáneamente.
3. Confirmar semántica de state=0/1 y listing sin filtro; discrepancia fuera del conjunto explícito falla. No usar generationdaterange
   (403 observado), expand de detalles no acreditado. El piloto no supone que Bsale sólo tiene esos estados universalmente.
4. Verificar por muestras la versión real de header + todos los hijos paginados antes de diseñar lote de escritura.
   No habilitar el PR Vendedores 26 hasta validar fuente comercial y frescura.

## Fase 1: diseño de carga (pendiente implementación y QA)
- Reutilizar cliente HTTP, limitador y validadores RAW; no ampliar a ciegas POINT OC33 ni disparar refresh de stock por ventas históricas.
- Plan persistente de ventanas por empresa/oficina/tipo/fecha, subdividir días con alto conteo, inventario de IDs por ventana, sin un full scan global.
- Cola persistente con unicidad (company_id, document_id), estado pendiente/en proceso/completo/error, lease recuperable,
  intentos y próximo reintento. Registrar manifiesto e IDs descubiertos atómicamente antes de avanzar el checkpoint.
- Descargar documento y details/references/sellers/attributes según contrato probado, paginar y verificar padre e identidad.
  Fetch fuera de la transacción; aplicar header/hijos/version_hash atómicamente, sin sobrescribir con versión más antigua.
  Conservar estado de anulados y referencias NC; no inferir venta a partir de OC, guía o cotización.
- Lotes cortos y límite por ejecución (documentos/requests/tiempo); un job reanudable, sin workers ilimitados. No esperar API con locks DB.
  Usar presupuesto que considere los crons existentes: limitador actual es local al proceso; decidir coordinación antes del backfill masivo.
- Ventana COMPLETA sólo si todos los IDs del manifiesto tienen bundle completo y reconciliación final por ID/estado/monto;
  no basta contar filas. Si cambia inventario, reabrir ventana; fallidos visibles y reparables, jamás skip silencioso.
- Mantener backfill histórico separado del incremental. Tras corte, refrescar ventana reciente con solapamiento,
  reconciliar períodos cerrados periódicamente y cambios/anulaciones según comportamiento API probado.
- No agregar índices ni activar crons sin EXPLAIN/medición y autorización. Pruebas de caída, 429, duplicados, hijos incompletos,
  reanudación, cambios de versión, documentos anulados, alcance multiempresa y no regresión de OC/Choferes.
- Fuente de lectura comercial: publicar sólo períodos conciliados, cobertura y timestamp de actualización; ventas netas (F+B-NC),
  compras de cliente y SKU por separado; validar devoluciones/referencias, atribución de vendedor y fechas de creación. No exponer payload RAW.

## Fases 2 y 3
Primero validar BC y completar Vendedores (cartera, recuperación, productos habituales/abandonados, foco, ventas).
Luego habilitar una oficina/empresa a la vez, con roles por empresa. Compras y rotación necesitan unidades base por SKU,
conversión caja/unidad, devoluciones, traspasos, recepciones y stock; ventas por sí solas no miden rotación real.
No decidir cobertura, frecuencia de crons ni tamaño final de lote sin mediciones en producción.

## Fase 0B: prueba de relaciones de ventas

Auditoría del 30-11-2026 aportada por operador: 6 boletas, 13 facturas, 2 NC. Cabeceras API/legacy coinciden; RAW no contiene estos 21. No se acredita integridad de líneas ni otros días.

Tras QA/despliegue del nuevo probe: `python -m backend.jobs.probe_bsale_sales --day 2026-11-30`.
Un documento activo por tipo (si no hay, se indica), descarga estricta de detalles, vendedores, referencias, atributos e impuestos del documento, revisión de cabecera antes/después, compara IDs, cantidades y montos de líneas con legacy, conserva todos los vendedores durante la prueba. Muestra compacta para terminal móvil; no persiste datos ni imprime payloads. Los impuestos requieren contrato/versionado propio para ventas, no modificar hash ni stock de OC33. Coincidencia parcial de legacy no certifica universo completo. Salida 0: tres muestras API verificadas (pueden diferir de legacy); 2: faltó alguna muestra; 1: error de setup. Contrastar semántica de estados, montos y devoluciones antes de producción. Documentación: https://docs.bsale.dev/documentos/ (secciones detalles, relaciones, impuestos, vendedores, atributos).
