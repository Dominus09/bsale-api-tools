# Quillotana Chat 6.1 · Piloto Melinka

Bandeja privada de WhatsApp para [chat.quillotana.cl](https://chat.quillotana.cl). GOWA mantiene el número vinculado. Cada contacto parte en **Manual**. Puedes iniciar conversaciones y responder sin gastar saldo de OpenAI.

## Comprobar el despliegue de Luna 6.1

Con la API de la versión 5.0 ya instalada, basta con redesplegar el chat. Conserva el volumen, las variables y una sola instancia. Comprueba que **Asistente y consumo**, `/health` y la respuesta de WhatsApp a `!prueba versión` muestren la misma versión y los mismos diez caracteres. Identifican el código Python que está ejecutando el servicio. Si difieren, revisa la rama, el commit del despliegue y si otro proceso atiende el número. Una respuesta HTTP 200 por sí sola solo indica que el servicio está disponible.

El historial se lee por páginas. La pregunta `!prueba qué productos he dejado de comprar` compara las últimas tres facturas agrupadas por día. Muestra hasta tres ejemplos ausentes en la fecha más reciente y fuera de la lista actual. Si no hay precios o stock verificables, puede mostrar el nombre y la fecha de compra sin cotizar. Una ausencia puntual no demuestra que el cliente haya abandonado el producto.

### Probar consultas de catálogo

En el piloto, después del RUT, envía `!prueba quiero 2 cajas de aceite de cual tienes ?` y luego `!prueba que aceite tienes ?`. Debe quedar una sola línea de dos cajas. Las marcas se filtran según el stock para la cantidad completa. Prueba `!prueba cuál es el más barato` y elige una opción por nombre o número. Al pedir el total, revisa que las dos cajas se hayan contado una sola vez. El catálogo y los cálculos se consultan sin llamadas al modelo.

### Probar la reposición conversacional

Usa el contacto autorizado y espera cada respuesta. El permiso para el historial sigue venciendo a los 15 minutos. Las compras de la demo son ficticias.

1. Envía `!prueba versión`, `!prueba hola` y luego `!prueba` seguido del RUT de prueba.
2. Pregunta `!prueba Luna, si fuera tu negocio, ¿qué traerías esta vuelta?`. Se priorizan las fechas distintas de compra y los productos frecuentes que no aparecen en la compra más reciente. Se contrastan las últimas tres facturas con los habituales de los últimos 180 días. Una compra anterior no demuestra que el cliente haya agotado el producto.
3. Si aparecen varias opciones, prueba `!prueba ¿por qué la segunda?` y `!prueba de esa dame dos cajas`. También puedes partir desde el menú con `!prueba del primero dos cajas y del tercero una` si hay tres opciones. Si ya tienes una cotización abierta, usa `!prueba agrega dos cajas de la opción 1` para distinguir la sugerencia de las líneas de tu lista.
4. Prueba `!prueba tengo harto aceite, ¿qué bebidas me recomiendas hasta 20 lucas por caja?`. La comparación toma una caja completa por producto. El tope se aplica por caja y no al carrito. `!prueba ¿y otras?` busca alternativas. Para comparar precios por unidad, pregunta `!prueba de esas, ¿cuál sale menos por unidad?`. Los packs quedan fuera de esa comparación.
5. Para retomar una cantidad o presentación pendiente usa `!prueba Luna, no caché, ¿cómo sigo?`. La ayuda deja intactas las cantidades.

Las preguntas abiertas pueden consumir un intento de IA. El modelo recibe el texto de la consulta y dos indicadores sobre la existencia de un menú y una cotización. Solo propone la intención, el alcance y los filtros. El chat valida las palabras y el monto, vuelve a consultar los permisos del ERP y aplica los criterios sobre los productos autorizados. Los resultados dependen de las compras, la lista Melinka y el stock vigente de Bodega Central. No se adjuntan al modelo facturas ni fichas. Si el límite de IA se agota, el asistente usa lo que pueda reconocer localmente o pide una aclaración. Los ejemplos de respuesta no crean pedidos en Bsale.

### Una prueba de principio a fin

1. En un contacto autorizado en Automático, inicia con `!prueba cambiar rut` para descartar una sesión previa de prueba y envía el RUT de prueba. Pregunta `!prueba alguna reposición que me recomiendes?` para revisar los motivos. La consulta personal mantiene los controles de acceso existentes.
2. Envía `!prueba necesito cotizar aceite`. Si el menú incluye Smartprice, prueba `!prueba dame el smartprice necesito 5 cajas, y súmame cristal de 470 lata 10’cajas y 5 pack de cristal x12 lata chica`.
3. Si quedan pendientes la variedad de Cristal y el tamaño del pack, prueba `!prueba la normal y los packs de 350`. Las opciones dependen del catálogo. Luna conserva la lista y permite reescribirla en varias líneas. Solo toma un tamaño relativo como pista para ordenar opciones.
4. Si se requieren múltiplos de dos, Luna pide ajustar la cantidad. Para probar una corrección, envía `!prueba 2 cajas de aceite y 10 pack de crsital`. Comprueba que proponga 2 cajas de Smartprice y 10 packs de 350 cc, manteniendo las 10 cajas de Cristal 470. Cuando aparezca la pregunta de actualización, responde `!prueba 1` para aplicarla o `!prueba 2` para conservar las cantidades anteriores.
5. Una vez que tengas las tres líneas con precio, escribe `!prueba listo` y luego `!prueba sí dale` para ver los subtotales y el total con impuestos.
6. Solo después de ver el total, `!prueba confirmo el pedido` genera un borrador para revisión cuando GOWA confirma el envío de la respuesta. El chat pasa a Manual. La demo se excluye. Para descartar la prueba abre **Ventas → Pedidos** y descarta el borrador.

### Ventas

- **Oportunidades** consulta la cartera completa de la ruta con la credencial privada del ERP. Habilita esta versión de la API solo si todos los operadores de la bandeja están autorizados para consultar esa cartera. Muestra el nombre comercial y un resumen de los últimos 180 días completos. Usa ventas de Bodega Central, descuenta devoluciones vinculadas y cuenta fechas distintas. Estima la frecuencia con la mediana de los intervalos cuando hay tres fechas o más. La cantidad habitual es histórica. Vuelve a cotizar antes de ofrecerla. El texto de saludo es editable y se copia manualmente.
- **Aprendizaje** permite a ventas asociar una expresión a una variante. Usa apodos de productos sin nombres de personas ni datos de contacto. Luna reconoce el apodo con una cantidad en una petición individual y confirma la asociación con el cliente. El equipo puede quitarla en cualquier momento.
- **Pedidos** conserva los borradores locales aunque termine la sesión de cotización. Antes de aprobar vuelve a verificar presentación, precio y stock. Verifica la identidad y el pago antes del ingreso manual en Bsale. Aprobar no envía mensajes ni crea documentos, reservas o despachos.
- **Descuentos** requiere configurar en la API del ERP `CHAT_MELINKA_POLICY_ID` con el ID de una estrategia expresamente autorizada para Melinka. Déjalo vacío hasta entonces. La consulta evalúa de una a ocho variantes elegibles en cajas completas con formato confirmado, sin reglas especiales. Al preguntar por un descuento, Luna puede indicar cuánto falta para el siguiente tramo permitido. El precio de lista se conserva. Si no puede verificar la política, deriva la consulta a ventas.

## 1. Crear la aplicación en Coolify

Detén el bot anterior con **Stop** y conserva su configuración. Deja GOWA funcionando. Para cotizar, despliega primero la API del ERP con la consulta privada de Melinka. Despliega después esta aplicación. Si ya la tienes instalada, conserva su volumen y las demás variables.

En **New Resource**, crea una aplicación desde GitHub. Elige el mismo servidor y la red privada `coolify` que comparte GOWA.

| Campo | Valor |
| --- | --- |
| Repositorio | `Dominus09/bsale-api-tools` |
| Rama | `feat/quillotana-chat` |
| Build Pack | `Dockerfile` |
| Base Directory | `/apps/chat` |
| Dockerfile Location | `/Dockerfile` |
| Ports Exposes | `8000`, sin publicar puertos en el servidor |
| Domains | `https://chat.quillotana.cl` con destino al puerto interno `8000` |
| Healthcheck | Deja desactivado el del panel. El Dockerfile ya comprueba `GET /health` en el puerto `8000`. |

Verifica que el DNS de `chat` apunte al proxy de Coolify. Usa **una instancia y un solo proceso**. En Docker independiente, fija un **Custom Container Name** único para evitar que dos versiones lean el mismo chat en paralelo. Desactiva despliegues automáticos y de vista previa. Si no puedes fijar el nombre, detén la versión anterior con **Stop** antes de cada **Deploy**.

## 2. Configurar variables y almacenamiento

En **Environment Variables** agrega los valores solo para ejecución (*Runtime*). Desmarca *Build* y evita incluir claves en Git, archivos públicos o capturas.

| Variable | Valor |
| --- | --- |
| `CHAT_USERNAME` | Usuario para entrar a la bandeja. |
| `CHAT_PASSWORD` | Mínimo 8 caracteres para el piloto. Usa una clave exclusiva. Para atender a clientes reales se recomiendan al menos 15 caracteres. |
| `CHAT_ORIGIN` | `https://chat.quillotana.cl` sin barra final ni puerto interno. |
| `CHAT_TEST_NAME` | Nombre visible del contacto de prueba. |
| `GOWA_TEST_PHONE` | Celular del contacto autorizado que escribe al número vinculado. Formato `569XXXXXXXX`, solo dígitos. |
| `GOWA_URL` | `http://gowa-<id>:3000`. Sustituye `gowa-<id>` por el nombre interno completo del contenedor GOWA. |
| `GOWA_DEVICE_ID` | ID exacto de **Devices** en GOWA, con sus espacios originales. |
| `GOWA_BASIC_AUTH` o `GOWA_DEVICE_KEY` | Elige una. Usa el par `usuario:contraseña` del piloto o la clave existente del dispositivo con permisos de lectura y envío. |
| `OPENAI_API_KEY` | Opcional. Omítela para la primera prueba manual. |
| `CHAT_ERP_TOKEN` | Mismo secreto de servicio en la API del ERP y en Quillotana Chat. Genera un valor independiente con `openssl rand -hex 32`. Sin esta variable, el cotizador queda desactivado. |

**SQLite** viene por defecto. En **Persistent Storage** monta un volumen exclusivo en `/data` con permiso de escritura para el UID `10001`. Deja `CHAT_DATABASE_URL` sin definir.

**PostgreSQL** es opcional. Configura `CHAT_DATABASE_URL` con la URL privada `postgresql://…` de una base vacía y exclusiva. Cambiar de base no migra conversaciones ni contadores.

## 3. Probar y controlar el consumo

1. Pulsa **Deploy**, comprueba que `/health` devuelva `200` e inicia sesión por HTTPS. Abre **Asistente y consumo → Verificar conexiones**. La revisión comprueba el dispositivo, lee el chat autorizado y consulta los datos del modelo sin generar respuestas. Si GOWA indica que no encuentra el dispositivo, revisa que el valor de `GOWA_DEVICE_ID` conserve los espacios y no incluya comillas literales ni `%20`.
2. En **Manual**, inicia una conversación con el contacto autorizado. Desde ese celular responde `!prueba ¿Cuándo despachan a Melinka?`. Espera unos segundos y revisa que aparezca en la bandeja.
3. Para probar IA, configura la clave, vuelve a desplegar y elige **Copiloto**. Pide un borrador y revísalo antes de enviarlo. **Automático** puede enviar respuestas reales a mensajes nuevos de prueba. Al reiniciar, los chats automáticos vuelven a Manual.

El piloto admite **20 intentos de IA al mes** en total, según la hora de Santiago. El presupuesto local inicial es **US$0,10**, ajustable hasta US$1. Con cero se desactiva la IA. Cada intento reserva US$0,004 hasta confirmar el costo estimado. Si falla la confirmación, la reserva se mantiene. Rige el primer límite que se alcance. Verifica la facturación real en OpenAI.

## 4. Cotizar para Melinka

Para actualizar desde 3.5 con catálogo, identificación e historial operativos, redespliega solo **Quillotana Chat** desde `feat/quillotana-chat`. Conserva el volumen, el token y las variables actuales. Después del reinicio, activa **Automático** en el contacto autorizado y vuelve a identificar el negocio. Las conversaciones y los contadores se conservan.

### Reposición y atención de ventas

- `!prueba qué me falta reponer` cruza los productos frecuentes con las tres últimas facturas. Dos facturas del mismo día cuentan como una fecha para el mismo producto. Sugiere hasta tres opciones fuera de la lista con precio y stock comprobados. Es una orientación comercial. El asistente desconoce el inventario del negocio.
- `!prueba qué me recomiendas de mi último pedido` prioriza la factura más reciente. Si no puede cotizar esos productos, avisa antes de mostrar otros habituales. La consulta vuelve a validar el acceso al historial.
- `!prueba cotiza mi última factura` prepara una lista editable con las cantidades facturadas antes de devoluciones y precios actuales. Solo toma una factura, aun cuando haya varias del mismo día. Requiere una lista vacía. Ante líneas ambiguas o faltantes, pide revisión. Nunca registra un pedido.
- Prueba `!prueba una caja de Vital sin gas 600 cc`. Si hay un complemento compatible, aparece aparte con el precio. La sugerencia automática se muestra una sola vez en listas cortas. Son pares definidos por presentación, no un pronóstico de demanda. Para consultar de nuevo usa `!prueba qué más me recomiendas`. Para añadirlo tras comprobar el precio y la disponibilidad, indica la cantidad con `!prueba agrega 2 cajas de la sugerencia`.
- `!prueba súmale una caja a la Vital sin gas`, `!prueba quita la Vital con gas` y `!prueba deja el producto 1 en 3 cajas` modifican la cotización. Si hay dudas sobre la presentación, el chat pide precisión. Para saber el contenido de una caja, pregunta `!prueba cuántas trae la caja` y contesta con el nombre o la línea si hace falta.
- Con un menú de marcas abierto, prueba `!prueba la más económica de 900 cc`. Se compara el precio por unidad o pack del mismo tamaño con disponibilidad para la cantidad indicada. El cliente elige antes de añadirla.
- `!prueba vendedor`, una solicitud explícita de confirmar el pedido o un reclamo reconocido dejan la conversación pendiente en **Manual** tras el envío de la respuesta. En Copiloto se debe enviar el borrador sin editar. Ventas puede revisar la lista temporal en la bandeja. La identificación se cierra. El equipo confirma pagos, descuentos, pedidos y despachos. Esta aplicación no reserva stock ni escribe pedidos en el ERP.

### Listas largas por WhatsApp

El cotizador conversacional admite hasta **90 presentaciones distintas** por lista. Para más de ocho productos en un mensaje, escribe cada uno en una línea con cantidad, unidad, nombre y formato. El límite por mensaje es de 4096 bytes después de `!prueba`. Si lo superas, divídelo en bloques y espera una respuesta entre envíos. La herramienta manual de la bandeja permite hasta ocho productos.

Las cotizaciones extensas se dividen en páginas de hasta seis productos. Prueba `!prueba detalle 1`, `!prueba siguiente` y `!prueba anterior`. El total incluye toda la lista y el chat vuelve a revisar precio y disponibilidad para todos los productos antes de mostrarlo. Si cambia un precio, pide una nueva confirmación. Si falta stock, indica qué línea debes revisar.

### Prueba temporal con compras reales por RUT

La opción está desactivada por defecto. Para probar el flujo habitual con datos reales, usa un celular de prueba bajo tu control. Ese número podrá consultar las compras de cualquier RUT que corresponda a una única ficha activa de Melinka en la empresa 3, aunque la ficha tenga otro WhatsApp. La API solo lee la información. La ficha y su verificación se mantienen intactas.

1. En Coolify, **solo en la API del ERP**, configura estas dos variables de ejecución antes de desplegar. Usa valores sin comillas.
   - `CHAT_PILOT_RUT_PHONE` debe tener el mismo valor que `GOWA_TEST_PHONE` del chat. Es el celular que escribe al bot, en formato `569XXXXXXXX`.
   - `CHAT_PILOT_RUT_UNTIL` indica el último día de prueba incluido, con formato `AAAA-MM-DD`, hora de Santiago.
2. Despliega la API y después el chat. No se necesitan migraciones ni nuevas variables en el chat. Activa **Automático** en tu contacto de prueba.
3. Envía `!prueba Hola`. Cuando el asistente te lo pida, escribe `!prueba` seguido de un espacio y un RUT de Melinka con dígito verificador. En la bandeja debe aparecer **Piloto por RUT · Datos reales**. El asistente muestra hasta tres facturas y sugiere productos frecuentes con precios vigentes cuando hay stock. Si el detalle es largo, resume cada factura con su fecha y número de líneas. Si ya pediste productos, retoma la cotización.
4. Para probar otra ficha escribe `!prueba cambiar rut` y repite la identificación. Para cerrar, vuelve a **Manual**. Los mensajes con compras se conservan en WhatsApp, GOWA y la bandeja. Elige cuidadosamente quién puede acceder a ellos.

La API comprueba la autorización del servicio, el número y el vencimiento en cada consulta. El chat solo solicita esta excepción para el remitente principal de GOWA. Los números de `CHAT_EXTRA_TESTS` conservan la verificación normal. Si falta una variable, hay un error en su formato, los números difieren o ya pasó la fecha, vuelve a regir la verificación habitual. Para desactivar la excepción antes de tiempo, quita las dos variables de la API y redespliega la API. Pasa el chat a Manual para cerrar la sesión.

### Prueba conversacional

1. Completa el saludo y el RUT. Espera la respuesta de cada paso.
2. Prueba `!prueba que me recomiendas de mis compras anteriores?`. Debes ver hasta tres productos habituales con precios actuales de Melinka y stock confirmado, o un aviso si faltan opciones. Con una cotización en curso se conservan las cantidades y se excluyen los productos ya elegidos. Para ver fechas, productos y cantidades facturadas, pide `!prueba historial` aparte. Fuera del piloto por RUT se requiere el WhatsApp principal verificado para ese RUT.
3. Envía `!prueba necesito cristal de 470 y cristal pack x12`. El asistente conserva los dos productos mientras espera las cantidades.
4. Responde `!prueba 10 cajas cristal 470 y 10 packs de cristal x 12 lata 350`. La segunda frase completa la lista. También puedes responder `!prueba 10 cajas y 10 packs`. Cuando el ERP identifica una caja con dos packs de 12 latas, se cotizan diez packs, equivalentes a cinco cajas. Se respeta el múltiplo de venta del ERP.
5. Si aparece el menú de Cristal, responde `!prueba la normal nomás` o prueba `!prueba la normal nomás y agrégame 5 cajas de escudo`. Aclara las demás presentaciones que indique el catálogo. La disponibilidad real puede cambiar.
6. Revisa el precio unitario y corrige una cantidad con `!prueba mejor que sean 6 packs` si hay una sola línea de packs. Con varias, usa `!prueba producto 2: 6 packs`. Envía `!prueba listo` y luego `!prueba si dale`. Una respuesta afirmativa solo termina el cálculo si el asistente ya preguntó por el total. También puedes pedir `!prueba total` directamente. Para salir de la demo escribe `!prueba salir`.

La interpretación de pedidos complejos usa como máximo una consulta a Luna por turno procesado. Solo recibe el texto apto del turno y un resumen de lo solicitado por el cliente, sin adjuntar fichas, identificadores, notas, precios, existencias ni sugerencias privadas. La respuesta estructurada propone productos y cantidades. El sistema valida los datos, busca las variantes en el ERP y calcula localmente. Con el límite alcanzado o ante una respuesta fallida, intenta reconocer la solicitud con las reglas locales. Si los datos no bastan, pide una aclaración. Las elecciones simples, los cálculos, las sugerencias del ERP y los comandos de cierre no consumen tokens.

### Cantidades en el mismo orden

Prueba con `!prueba necesito mistral de litro, mistral de manzana, cristal lata 470, cristal x12 lata, escudo 470, y aceite`. El chat muestra las seis líneas. Responde `!prueba 12, 24, 240, 20, 120, 12 en unidades`. Las cantidades se asignan en el orden de los productos pendientes. Si falta una cifra o la unidad es ambigua, se conserva la lista para aclararla.

Cuando una línea es un pack y pediste unidades, el asistente solicita confirmación antes de cobrar packs. El tamaño x12 indica el contenido del pack. La cantidad de packs por caja se obtiene del ERP. Para elegir una presentación puedes usar el número del menú, `!prueba la normal` o `!prueba la de 350 cc` cuando identifican una sola opción.

Si hay muchas variedades de aceite, el chat ofrece hasta cinco presentaciones por página con precio de Melinka y stock suficiente en Bodega Central para la cantidad pedida. Prueba `!prueba qué marcas tienes`, `!prueba más` y `!prueba anterior`. Elige por marca y formato o usa `!prueba 1` para la primera opción de la última página mostrada. Al elegir por número, si el precio o la disponibilidad cambiaron, el chat actualiza el menú para que vuelvas a elegir. Se mantienen las cantidades y los demás productos. Estas consultas no consumen OpenAI.

Mientras el asistente espera una aclaración, puedes reenviar los mismos productos en el mismo orden con sus cantidades explícitas, uno por línea. El chat usa las nuevas cantidades una sola vez y conserva las presentaciones ya elegidas. Revisa unidades, packs y cajas antes de solicitar el total.

### Prueba desde WhatsApp

Elige **Automático** solo para el contacto de prueba autorizado. En **Copiloto** solicita el borrador en cada paso y envíalo tal como aparece para que avance la conversación. El piloto exige `!prueba` seguido de un espacio o un salto de línea en cada mensaje entrante. Espera la respuesta de cada paso.

1. Escribe `!prueba Hola`. El asistente pide el RUT del negocio.
2. Escribe `!prueba` seguido de un espacio y el RUT con dígito verificador. Se aceptan puntos y guion. Si ya indicaste los productos, se retoma esa consulta.
3. Envía `!prueba 2 cajas de Cristal clásica 470`. Si hay varias presentaciones, elige una con `!prueba 1` o un nombre inequívoco como `!prueba la Ultra`.
4. Envía `!prueba agrega 1 caja de Cristal Ultra 470`. Revisa el precio por unidad y por caja, y las cantidades. También puedes enviar varias líneas juntas, separadas por saltos de línea, comas, «y» o «+». Puedes completar cantidades y unidades en el siguiente mensaje. Para listas largas sigue las indicaciones anteriores.
5. Escribe `!prueba listo`. Cuando el asistente ofrezca calcular el total, responde `!prueba sí`. Si el cliente pide expresamente `!prueba total` o `!prueba subtotal`, también se revisa la cotización completa.

El asistente consulta el ERP al calcular. Si cambia el precio después de mostrarlo, solicita otra confirmación. Si falta precio, disponibilidad o formato, o si el stock es insuficiente, queda pendiente el total. Solo se muestran subtotales y total con impuestos al contar con todos los datos. Se redondea cada subtotal en pesos y se suman los importes mostrados. No se aplican descuentos ni se crean pedidos o reservas.

Para cambiar una cantidad usa `!prueba producto 1: 3 cajas`. Para reemplazar una presentación usa `!prueba producto 2: 1 caja de Cristal Ultra 470`. Para quitar una línea escribe `!prueba quitar 2`. Puedes escribir `!prueba ver lista`, `!prueba vaciar` o `!prueba cambiar RUT`. El detalle de la conversación indica la etapa, si hay personalización y el número de líneas. La sesión vence a los 15 minutos de inactividad del cotizador. Se reinicia al cambiar el RUT, resolver el chat, pasar a Manual o reiniciar el servicio.

### Demo de sugerencias desde el WhatsApp principal

Solo el número de `GOWA_TEST_PHONE` puede iniciar la demo. Comprueba que sea tu celular de prueba antes de activar **Automático**. Los números adicionales de `CHAT_EXTRA_TESTS` siguen el flujo con RUT. No hace falta cambiar variables ni editar fichas del ERP.

1. Envía `!prueba demo` por separado. Se reemplaza la cotización en curso por una nueva, con la etiqueta **Demo · Compras ficticias**.
2. El historial de ejemplo incluye Cristal clásica, Cristal Ultra y Escudo Silver en lata de 470. El chat presenta hasta tres sugerencias con presentación inequívoca, precio de Melinka vigente y stock para una caja en Bodega Central. Si no hay opciones disponibles, puedes escribir otro producto con su cantidad.
3. Si aparece una opción, prueba `!prueba 2 cajas de la opción 1`. Espera la respuesta antes de enviar `!prueba listo` y confirma con `!prueba sí`. Si el precio cambia, el asistente vuelve a pedir confirmación.
4. Envía `!prueba salir` para descartar la lista y volver al inicio con RUT. También termina al pasar a Manual, resolver, reiniciar el servicio o tras 15 minutos de inactividad.

La demo simula la selección de productos habituales. Usa el catálogo del ERP en modo de solo lectura, sin consultar clientes ni compras reales, crear pedidos ni reservar stock. Iniciarla y consultar las sugerencias no consume IA. Interpretar mensajes complejos durante la demo sí puede consumir una consulta. El número de prueba conserva su estado de verificación en el ERP.

### Identificación y sugerencias

La API privada recibe RUT y teléfono en el cuerpo de las solicitudes POST de identificación e historial. Para personalizar se requiere una coincidencia única con un cliente activo de Melinka de empresa 3. Salvo en la prueba temporal por RUT, también se exige su teléfono principal validado para WhatsApp en la última edición de la PWA de vendedores. Con un RUT válido sin coincidencia, el asistente cotiza con la misma lista Melinka sin sugerencias personales ni información sobre la cuenta. Si la API falla, revisa el estado del chat antes de continuar. Un 503 en la verificación puede requerir revisar el acceso de la API a la tabla de contactos.

El endpoint `/api/chat/melinka/customer` devuelve el tipo de acceso y hasta tres IDs de variantes con compras en al menos dos días de los últimos 180 días completos de Bodega Central. Se consideran devoluciones y se priorizan frecuencia y recencia. El chat comprueba precio y stock antes de sugerirlas. Esta consulta omite montos históricos, nombres de clientes y cantidades anteriores.

El RUT recibido se sustituye por una marca en la bandeja. El chat mantiene el dato en memoria para su verificación durante un máximo de 15 minutos. El mensaje original sigue existiendo en WhatsApp y GOWA. Los pasos de identificación, consulta de compras y cálculo se hacen sin llamadas a OpenAI. Para otras consultas, cuando el ERP está configurado, Luna recibe el último mensaje apto y una indicación de la etapa de atención. Las preguntas frecuentes sobre impuestos, contenido de cajas y días habituales de despacho se resuelven localmente.

### Últimas compras facturadas

En modo normal, envía `!prueba historial` para consultar las tres últimas facturas, o `!prueba qué compré la última vez` para ver solo la más reciente. Para páginas largas usa la indicación de continuación, por ejemplo `!prueba historial 2`. El historial conserva la lista que estás cotizando. Para practicar sin una identidad real, entra con `!prueba demo` y luego escribe `!prueba historial`.

Cada consulta real llama a `POST /api/chat/melinka/history` y vuelve a comprobar la coincidencia entre el RUT y el WhatsApp principal o el permiso temporal del operador. El chat retiene el RUT solo en memoria hasta 15 minutos desde su recepción. Cambiar de cliente, reiniciar la aplicación, pasar a Manual o resolver el chat termina la identificación. Las consultas no llaman a OpenAI. El texto mostrado queda en la conversación de WhatsApp, GOWA y la bandeja del equipo.

Solo se consideran facturas activas de Bodega Central de la empresa 3, tipo de documento 6. Las cantidades corresponden a lo facturado, antes de devoluciones. No se muestran folios, montos, RUT ni datos de contacto. Un detalle incompleto o un error del ERP impide mostrar la consulta parcial. Las pruebas utilizan documentos y contactos ficticios.

### Cotización manual

En **Manual** o **Copiloto** pulsa **Cotizar** para trabajar directamente como vendedor. Busca por nombre o código de barras y elige la presentación. Pulsa **Agregar otro producto** para armar una lista, edita o quita productos y verifica la cotización. El mensaje propuesto parte en **Precio unitario**. El total interno y las existencias se muestran al operador. **Insertar en mensaje** prepara un borrador para que tú lo envíes. Si el cliente pide el total, vuelve a **Cotizar → Volver a verificar → Total final**. La selección manual se conserva en memoria al insertar el borrador hasta cambiar de chat, resolverlo, recargar o elegir **Nueva cotización**.

El catálogo usa `GET https://api.quillotana.cl/api/chat/melinka/catalog` con empresa 3, lista Melinka 16 y Bodega Central 1. La búsqueda usa una copia de hasta 30 segundos. Cada cotización nueva consulta al ERP los datos sincronizados con Bsale. Se admiten 24 horas de antigüedad para el precio y 2 horas para el stock. Si el diagnóstico falla, revisa `CHAT_ERP_TOKEN` en ambos servicios ante un 403 y la versión de la API ante un 404.

## Alcance y vuelta atrás

La bandeja recibe solo textos nuevos de contactos autorizados que comiencen con `!prueba` y un espacio. Excluye grupos, adjuntos y mensajes enviados desde el teléfono vinculado. Cada consulta revisa hasta 100 mensajes por contacto de las últimas 24 horas. Una interrupción larga puede dejar mensajes fuera. Sin ERP, la IA puede recibir las instrucciones y hasta seis mensajes aptos. Usa datos de prueba y contactos que hayan aceptado participar.

Si un envío queda sin confirmar, revisa WhatsApp antes de repetirlo. Para volver al piloto anterior, deja los chats en Manual, detén esta aplicación y respalda el volumen o la base. Confirma que se detuvo antes de iniciar el bot anterior. Conserva el almacenamiento para recuperar conversaciones y contadores.
