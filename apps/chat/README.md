# Quillotana Chat 2.0 · Piloto Melinka

Bandeja privada de WhatsApp para [chat.quillotana.cl](https://chat.quillotana.cl). GOWA mantiene el número vinculado. Cada contacto parte en **Manual**. Puedes iniciar conversaciones y responder sin gastar saldo de OpenAI.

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

Abre **Asistente y consumo → Verificar conexiones** y revisa el indicador del ERP. En **Manual** o **Copiloto**, pulsa **Cotizar**, busca por nombre o código de barras y elige la presentación. Ingresa la cantidad y pulsa **Verificar precio y stock**. Puedes **Insertar en mensaje** y editar el borrador sin enviarlo. Vuelve a verificar si lo dejas pendiente. El cliente ve si alcanza el stock para lo pedido. El inventario completo queda en la vista del operador.

Desde el número autorizado prueba `!prueba quiero 20 cajas de Cristal 470`. En Copiloto pide la sugerencia y revisa el borrador. Para responder a un menú ya enviado, usa por ejemplo `!prueba 1`. El chat conserva la cantidad y comprueba de nuevo la variante seleccionada. Las opciones duran 15 minutos, solo en el mismo chat y mientras el mensaje enviado coincida con el menú original. El piloto automático atiende una presentación por consulta. Actívalo únicamente si quieres que envíe respuestas reales.

El servidor consulta `GET https://api.quillotana.cl/api/chat/melinka/catalog` con una credencial de solo lectura. El alcance es la empresa 3, lista Melinka 16 y disponibilidad de Bodega Central 1. La búsqueda usa una copia de hasta 30 segundos. Cada cotización nueva vuelve a consultar el ERP. Los datos provienen de la sincronización con Bsale. Se admite una antigüedad máxima de 24 horas para el precio y 2 horas para el stock. Si un dato falta o está vencido, o si no hay existencias suficientes, el cliente no recibe un total. El precio bruto incluye impuestos. Se multiplica por unidades de venta y se redondea el total en pesos. No se aplican descuentos ni se crean pedidos o reservas.

La búsqueda, los cálculos y las consultas que reconoce el cotizador no usan tokens. El resto de la conversación sigue usando la configuración de Luna. Si el diagnóstico devuelve 403, revisa que ambas variables sean idénticas. Ante un 404 comprueba la versión de la API. Ante un 503 revisa su estado y la sincronización. Para desconectar el cotizador, quita la variable de ambos servicios y vuelve a desplegarlos.

## Alcance y vuelta atrás

La bandeja recibe solo textos nuevos de contactos autorizados que comiencen con `!prueba` y un espacio. Excluye grupos, adjuntos y mensajes enviados desde el teléfono vinculado. Cada consulta revisa hasta 100 mensajes por contacto de las últimas 24 horas. Una interrupción larga puede dejar mensajes fuera. Al usar IA, la aplicación envía las instrucciones y hasta seis mensajes a OpenAI. Usa datos de prueba y contactos que hayan aceptado participar.

Si un envío queda sin confirmar, revisa WhatsApp antes de repetirlo. Para volver al piloto anterior, deja los chats en Manual, detén esta aplicación y respalda el volumen o la base. Confirma que se detuvo antes de iniciar el bot anterior. Conserva el almacenamiento para recuperar conversaciones y contadores.
