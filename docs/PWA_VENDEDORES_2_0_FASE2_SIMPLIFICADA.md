# Vendedores 2.0 — fase 2 simplificada, prioridad cartera y ventas

Decisión 2 dic: apoyar al vendedor antes que fiscalizar. Se retira de este PR el borrador anterior de GPS, fotos obligatorias, resultados comerciales declarados y cierre. No aplicar antigua 073. Nueva 073 agrega una tabla de marcas de atención, sin GPS, evidencia, motivo ni cierre obligatorio. Visitado/no visitado o contactado/no contactado según canal, con pendiente separado y corrección por estado esperado. Cuenta/jornada propia, fecha servidor, sin writes legacy. Solo online en esta fase. No introducir variables ni R2.

Mi cartera: clientes activos del rutero empresa 3, vinculados al vendedor autenticado; incluye telefónicos no programados. Consulta de solo lectura a distribuidora.v_sales (vista existente empresa 3 oficina 1), sin IDs fijos de vendedores, historial del cliente sin importar vendedor histórico. Facturas/boletas válidas según vista, 180 días; 30+ días desde última compra registrada; sin historial en 180 días no significa nunca compró. Monto facturado bruto, sin NC, no es venta neta. Ficha con últimos 10 documentos, top 10 productos por frecuencia documental, sugerencias de SKU comprados en >=2 documentos y sin compra registrada en 30 días (entre los 30 más frecuentes). Tipo/producto/variante y código de catálogo, fallback explícito. No compartir clientes fuera de cartera ni costos, márgenes, tokens o payload. Sin compras ficticias. No considerar 30 días como clasificación oficial de clientes recuperados.

Limitaciones: verificar cobertura, frescura y tiempos de v_sales y detalles en producción antes de uso general; no asumir cobertura RAW de facturas/boletas. Plan futuro: reconciliar con RAW cuando se compruebe completitud, medir frecuencia individual, validar stock/precios y recuperación real por meses, catálogo/ofertas/foco semanal. Sin GPS, fotos, offline persistente, cron nuevo, metas, reportes de control o cierre obligatorio en este piloto. Validar móvil y QA antes de aplicar nueva 073 e integrar. No tocar Choferes, crons, Bodega, app anterior.

## Rutero 2.0 · primer corte

Usar la revisión actual de 073 después de QA y autorización, incluso si ya se
instaló la versión simplificada previa. Verificar las tres tablas en analytics
antes del despliegue. No aplicar el borrador anterior de visitas. No se modifica
bsale.rutero ni se activan trabajos automáticos.

- En Gestión vendedores PWA, solo OWNER puede elegir un jueves de referencia.
  Hasta entonces continúa la programación semanal. Cada 14 días según calendario
  chileno, vendedor_3 mantiene juntos Achao y Curaco de Vélez. Dalcahue sigue
  semanal. El cambio respeta jornadas iniciadas. Melinka solo aparece en llamadas
  y cartera. Se conserva la regla anterior de sábado en este corte.
- Llamadas permite registrar contactos o intentos fallidos incluso sin visitas,
  con semana de lunes a hoy, filtros y acceso solo a la cartera activa propia.
  Confirmar cada intento. Si se pierde conexión, actualizar y comprobar el último
  resultado antes de volver a marcar. La clave de petición evita duplicar reenvíos
  del mismo evento. No implica compra, asistencia ni cumplimiento presencial.
- La vista de sugerencias OWNER revisa documentos RAW disponibles de los últimos
  90 días cerrados para empresa 3 oficina 1 y vendedores Bsale 85/80/59/89.
  Se muestran clientes fuera del rutero activo, incluidos inactivos identificados.
  Validar sector y día en el editor existente. No asigna por nombre ni escribe
  en el rutero. No garantiza primera compra histórica. El historial de producto
  del piloto sigue en la fuente previa hasta migrar métricas y notas de crédito.
