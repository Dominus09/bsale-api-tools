# Ventas Bsale: reconstrucción desde fuente, fase 0 — BC

## Alcance y decisiones
Piloto explícito empresa 3 / oficina 1 / tipos activos 1, 6, 9 (boleta, factura, nota de crédito).
Recuperar el histórico de Bodega Central de 2025 y 2026. Mantener la sincronización operativa diaria.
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

## Fase 1A: piloto persistente de escritura BC (propuesto)

Resultado real reportado 02-12-2026: probe 30-11 completó 3/3 muestras (boleta 2 líneas/1 vendedor/1 impuesto; factura 2/1/1; NC 4/1/2), sin diferencias de líneas/vendedores contra legacy. No acredita universo completo, anulaciones (muestra activa) ni atribución de NC cuando no hay references.

Nueva migración propuesta: `backend/sql/bsale_raw/proposals/013_sales_sync_pilot_PROPOSED.sql` (no aplicar hasta QA y aprobación; no es la 073 PWA). Agrega cuatro tablas RAW; explícita, transaccional, no reejecutable sobre objetos existentes. Verificar rol de backend con permisos; no conceder acceso público a payloads.

Tras QA, migración manual y despliegue confirmado, solo en contenedor backend de analytics:

    python -m backend.jobs.sync_bsale_sales_pilot --day 2026-11-30 --apply

    python -m backend.jobs.sync_bsale_sales_pilot --day 2026-11-30 --status

Carga un día cerrado empresa 3 oficina 1 tipos 1/6/9 validados. Tres manifiestos por fecha, persistencia de IDs/estado/cliente/monto, cola por documento, reanudación de claims bajo lock de sesión por empresa; no se mantiene una transacción durante HTTP. Límite 25 documentos intentados por ejecución (1..50 configurable), 350 GET lógicos y 480 segundos antes de iniciar nuevas consultas; los reintentos HTTP tienen límites propios y pueden prolongar una consulta ya iniciada. Si se requiere límite duro, envolver en `timeout 15m` cuando esté disponible. 1 req/s local, no coordina cuotas globales con crons. Ventana piloto hasta 250 documentos por tipo/día: excederla bloquea explícitamente, futura partición antes de expandir. Error conserva avance y programa reintento; 401/403/429 detienen el lote. Repetir comando para reanudar, sin `--refresh` (este último vuelve a descargar todos los bundles del día). Modo status no consulta API ni escribe filas.

RAW reutiliza 006 para cabecera/detalles/referencias/vendedores/atributos. Impuestos se conservan en sales_document_meta, hash extendido sobre versión base + impuestos y log de cambios propio; no se toca log OC ni se dispara stock. Guardado y confirmación de cola en una transacción; guarda payloads completos de relaciones consultadas, no confundir con devoluciones /returns que se integrarán después. Guard contra sobrescribir un documento con alcance distinto o versión más reciente. Comparación final exacta del manifiesto contra API de nuevo, IDs RAW, estado/cliente/monto, reconstrucción del hash desde payloads persistidos de header, hijos e impuestos, coherencia de conteos. Si una fila desaparece de la API no se borra ni marca automáticamente: ventana bloqueada y requiere diagnóstico. Si un hijo falta o se corrompe, reencola. Estado completo es una conciliación puntual, no certificación contable ni garantía de inmutabilidad futura: cambios de hijos con header sin cambios requieren recarga periódica explícita, y referencias/devoluciones deben validarse para ventas netas y rotación. No habilitar consumidores comerciales aún.

Pruebas requeridas: PG16 aislado (persistencia parcial, claim interrumpido, idempotencia, rollback atómico, hash de impuesto, detalle faltante, ausencia API, lock, scope y límites); regresión OC y auditoría existentes. Antes de pasar a noviembre completo: verificar los 21 IDs del día, repetir sin refresh, ejecutar refresh y comparar contadores. Pendientes posteriores: runner de rango mensual/incremental con estado y presupuesto coordinado, resolver diferencias de alcance y devoluciones, fechas creación clientes, lectura comercial, ampliar a otras oficinas/empresas. Sin cron nuevo ni variable nueva en este piloto.

## Fase 1B: carga histórica por rangos (propuesta, sin nueva migración)

Resultado de producción aportado por operador: 30-11-2026 pasó de 23/25 a 25/25 (6 boletas, 13 facturas, 6 NC, cero errores). Dos facturas inicialmente fallaron SnapshotValidationError y luego extracción y persistencia exitosas; causa exacta inicial no comprobada. Cuatro NC se generaron el 02-12 con emisión 30-11: la fecha de emisión cerrada no es inmutable. Registrar fase de error con archivo/función/línea segura, sin mensajes ni payloads. Al cambiar inventario conservar documentos activos con cabecera idéntica; nuevos/cambiados/reaparecidos reencolados, retirados inactivos, sin borrar RAW. 

Después de QA y despliegue, primero tres días cerrados como control: 

    python -m backend.jobs.sync_bsale_sales_range --from 2026-11-28 --to 2026-11-30 --apply

Luego noviembre completo:

    python -m backend.jobs.sync_bsale_sales_range --from 2026-11-01 --to 2026-11-30 --apply

Consultar con el mismo rango y --status en lugar de --apply, sin API ni escrituras. Repetir --apply si hay pendientes; omite días ya conciliados según registro, sin asumir que la API no cambió. --recheck vuelve a inventariar incluso los días completos; cambios sólo de hijos con cabecera idéntica requieren --refresh del piloto por día (futuro incremental). Un trabajador, lock de empresa durante rango, una visita por día por ejecución (máx. 50 documentos/día); no repetir en bucle ante fallas. Presupuesto compartido 2400 GET lógicos, 60 min para iniciar solicitudes, 1 req/s local, retries HTTP ya iniciados pueden extender el límite. 401/403/429 persistentes detienen el rango; falla de inventario/BD detiene con diagnóstico, error por documento mantiene cola y permite otras fechas. Modo read-only muestra días completos y totales sólo de documentos inventariados, no un porcentaje inventado del mes. Ventana >250 docs/tipo/día sigue bloqueada hasta implementar partición. Sin cron nuevo, variables, migración ni cambios de OC, stock, PWA. No ejecutar múltiples backfills ni ampliar a otras oficinas antes de validar cuotas, duración y conciliación real. No declarar ventas netas/rotación hasta integrar devoluciones y revisar atribución.

## Fase 1C: estabilidad y velocidad controlada

Prueba real 28–30 noviembre: 43/45 documentos guardados, 29 sin documentos, 30 omitido por conciliación registrada. Dos facturas (3999928/3999929) fallaron en comparación del hash de cabecera antes/después de descargar hijos, sin conocer todavía los campos reales que cambiaron. No se relaja la validación: reintento completo único de la observación ante ese error específico (mantiene manifiesto y presupuesto), persistente → cola de error existente. Diagnóstico con nombres de campos permitidos, cantidad de otros y ubicación de código, sin valores/payloads. Avance por documento/etapa y resumen HTTP real con reintentos.

Nuevo parámetro opcional --rps 1|2|3 en el runner por rangos, predeterminado 1 sin cambiar ningún cron ni limitador externo. Ensayar primero con 2 req/s en rango acotado bajo observación y verificar despachos, 429/5xx y tiempos antes de probar 3. El límite es local al proceso, no una cuota coordinada de la empresa. Un 429 observado en esta sesión pausa antes del próximo GET lógico aunque el cliente HTTP haya recuperado la respuesta; no elimina los reintentos internos acotados. Tras QA/merge/despliegue: repetir 28–30 noviembre con --apply --rps 2, no usar --recheck ni --refresh para esta recuperación. Sin migraciones/variables. Si persiste error de cabecera, revisar etiquetas seguras; no descartar campos sin verificar contrato real. Sin garantía de completitud futura y sin habilitar consumidores todavía.


## Fase 1D: descargar todos los lotes elegibles del día

Operador confirmó que al repetir noviembre recuperó los 31 documentos pendientes
del 05-11 (inventario 81, primer lote 50). El runner por rangos ahora usa
--max-documents como tamaño de lote lógico (1..50); por defecto continúa con los
demás lotes del mismo inventario antes de la conciliación final. No modifica
transacciones atómicas por documento ni el máximo de 250 documentos por tipo y día.
--single-batch mantiene la conducta anterior para pruebas acotadas. El piloto
de un día mantiene su límite original. No se repite inventario entre lotes ni se
reclama el mismo ID fallido en la misma pasada, incluso si su retry_at vence.
Si hay errores, presupuesto agotado o cambios en conciliación, se conservan
pendientes para próxima ejecución, sin certificar el día incorrectamente.
Los errores individuales no impiden trabajar fechas posteriores.

Velocidad: usar los parámetros ya desplegados --rps 2 y después --rps 3 si no hay
429/5xx ni degradación de operación. Límite oficial 3000 solicitudes/300s
(https://docs.bsale.dev/FAQ/); el presupuesto es local y no mide otros crons.
Mantener un solo proceso y pausa al observar 429. No se cambia el valor
predeterminado de 1 req/s, no se añade concurrencia y se conservan los límites
de tiempo/GET por ejecución. Tras validar y desplegar:

    python -m backend.jobs.sync_bsale_sales_range --from 2026-11-01 --to 2026-11-30 --apply --rps 2 --max-gets 4800 --max-minutes 120

Repetir con mismo rango sólo tras terminar ejecución anterior; no --refresh
ni --recheck para reanudar. --rps 3 sólo tras comprobar métricas y operación.
QA de día de 81 docs, reintento diferido y presupuesto compartido. La ejecución
actual del operador no debe interrumpirse por un redeploy. Sin SQL ni variables
nuevas, sin cambios en crons, OC, stock o PWA. Pendiente prueba en servidor.

## Tarea incremental BC en Coolify

Usar el backend que ya tiene RAW 013 y conexión a analytics. Una vez que
termine la carga manual y se despliegue el cambio, ejecutar una vez en la
terminal del contenedor y revisar el resumen antes de activar la tarea.

```sh
python -m backend.jobs.sync_bsale_sales_cron --apply
```

Crear una única tarea programada de Coolify con ese mismo comando, frecuencia
`*/15 * * * *` y timeout de 14 minutos si está disponible. No iniciar otro
scheduler en FastAPI. Para pausar, desactivar la tarea en Coolify. No requiere
migraciones, secretos adicionales ni cambios a OC, stock o legacy.

- Cada ejecución consulta la hora de America/Santiago en PostgreSQL. Revisa
  hoy (provisional, ventanas loading) usando la etiqueta de fecha de emisión
  Bsale con los filtros UTC existentes. HOY pendiente es normal incluso con
  todos los documentos guardados. Comprueba errores y bloqueos por separado.
- Entre las 01:00 y las 05:59 rota una fecha de los últimos siete días por
  ejecución, comenzando por ayer. Con el saldo completa días sin certificar
  desde 2025-01-01 hasta el menor entre hace ocho días y 2026-12-31. Procesa
  primero las fechas más recientes y deja errores
  y bloqueos al final. Desde las 06:00 intenta cerrar ayer si sigue pendiente.
- Compara ID, estado, cliente y total. Conserva los documentos sin cambios,
  respeta retry_at y detecta ausencias al conciliar sin borrar RAW. Los cambios
  exclusivos de detalle, impuestos o vendedor con cabecera idéntica requieren
  refresco explícito. Para fechas antiguas certificadas usar --recheck del
  runner de rangos si hay correcciones conocidas de cabecera.
- Lock de ventas por empresa compartido con cargas manuales. Si está ocupado
  se omite el turno. Antes de una carga manual larga conviene pausar la tarea.
  HOY, CIERRE y REVISION usan 1 solicitud/s y hasta 550 GET lógicos.
  Solo al entrar en HISTORICO entre 01:00 y 06:00 de Santiago se sube a
  3 solicitudes/s y 1650 GET totales por turno, descontando el consumo previo.
  Se mantienen el límite conjunto de 600 segundos, la sesión y el corte por 429.
  El histórico deja de iniciar consultas a las 06:00. Los reintentos pueden extender una consulta. Otras tareas de
  Bsale consumen cuota aparte. BUDGET conserva avance hasta el próximo turno.
  HTTP 401/403/429, errores persistentes o bloqueos requieren revisar los logs
  y pausar si se repiten. Ante fallas de inventario se interrumpe el turno.
  Límite heredado de 250 documentos por tipo y fecha.
- Verificar días cerrados con sync_bsale_sales_range --status indicando
  --from y --to. Revisar progreso nocturno y errores en Coolify. Si el proceso
  se interrumpe, el siguiente turno recupera los claims según el lock existente.

El límite de años aplica a HISTORICO. HOY, CIERRE y REVISION siguen activos
al cambiar de año. El 31 de diciembre pasa a revisión al comenzar enero.
Para verificar los 730 días ejecutar por separado en el backend tras el cierre.

```sh
python -m backend.jobs.sync_bsale_sales_range --from 2025-01-01 --to 2025-12-31 --status
python -m backend.jobs.sync_bsale_sales_range --from 2026-01-01 --to 2026-12-31 --status
```

### Estabilidad de la cabecera de ventas

Se admite una renovación de firma en urlXml solo entre lecturas HTTPS del
mismo recurso, con firma Signature, X-Amz-Signature o X-Goog-Signature en
ambas. La comparación conserva ruta, host, parámetros ajenos a la firma y
todos los demás campos. No se accede al enlace. RAW y su hash conservan la
primera cabecera íntegra. Si falta la firma o cambia el recurso, se mantiene
el reintento y luego el diagnóstico sin valores sensibles. Los registros con
el nombre del campo por sí solos no identifican el tipo de cambio.
