# Vendedores 2.0 — fase 2 simplificada, prioridad cartera y ventas

## Ficha comercial y cobertura RAW

Solo clientes activos del vendedor autenticado. Historial de Bodega Central,
empresa 3, oficina 1, independiente del vendedor histórico. Se leen 180 días
incluido hoy, con cobertura de 179 días cerrados. Montos de 30 días incluido
hoy, bruto de total_amount y neto de payload.netAmount, restando NC positivas
por emisión. El neto faltante no se estima. La última compra y los productos
usan solo tipos 1 y 6. Se excluyen anulados y ausentes. Cuando faltan días
de los últimos 30 cerrados se suspenden sugerencias. Sin acceso a costos
ni payloads completos desde el cliente. No calcular comisiones con esta ficha.

Quellón (solo OWNER) agrupa por comuna actual en bsale.clients y los cuatro
vendedores de ruta. Compara los tres meses calendario previos, sin montos en
meses incompletos. Un cliente que vuelve tras un mes no es necesariamente nuevo.
Validar con el backend de destino lectura RAW y catálogos. Probar la PWA en
móvil y verificar que la cuenta del vendedor solo vea su cartera.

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
  en el rutero. No garantiza primera compra histórica. La ficha y el historial de producto usan ventas RAW.
