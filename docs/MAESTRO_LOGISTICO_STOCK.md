# Stock V2 en el maestro logístico

El listado gerencial usa exclusivamente `bsale_raw.stocks.quantity_available`. Cruza empresa y variante con `bsale_raw.variants` vigente (state = 0 y missing_since nulo). Agrupa por código de barras recortando espacios y preservando ceros iniciales. Suma todas las oficinas, incluidas las auxiliares, con saldos negativos y sin volver a descontar reservas. El total no representa disponibilidad para venta en Bodega Central.

Se mantienen los permisos de todas las empresas activas. La cobertura indica qué empresas tienen cantidades conocidas en RAW y muestra la fecha más reciente de consulta a Bsale (api_fetched_at). Esa fecha no garantiza la actualización de todas las oficinas. Si faltan empresas, se indica cobertura parcial. No se completan faltantes con el motor antiguo. Un producto sin saldo conocido queda en «Sin datos de stock», separado de cero o negativo.

Se filtra antes de paginar. El total sale de la misma consulta con COUNT(*) OVER (). Un offset fuera de rango vuelve a consultar el total para corregir la página. El listado básico se mantiene independiente.

## Fotografías y diagnóstico

Cada proceso conserva en memoria el último árbol completo de GitHub. Al vencer los cinco minutos inicia una renovación en segundo plano. Hasta una hora desde la verificación puede usar el inventario anterior, identificado como tal. El arranque sin caché espera hasta un segundo. Si falta el inventario, «Todas» permite trabajar y los filtros de foto devuelven 503 para evitar clasificaciones falsas. Publicar invalida la copia del proceso y descarta respuestas en vuelo anteriores a la publicación.

En el registro master_page, photos_ms mide la espera del inventario y list_ms incluye conexión, consultas y preparación de filas. Para validar tras el despliegue, probar CERVEZAS, Sin foto, Con stock y búsqueda Cristal, repetir con caché caliente y comparar un código con las oficinas de RAW. Revisar las respuestas y duraciones del proxy junto a las de la API.
