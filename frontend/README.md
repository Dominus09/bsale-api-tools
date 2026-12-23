# Frontend ERP

## Conexión con la API en Coolify

El navegador usa `/api-upstream` en el dominio del ERP. El servidor Next lee
`API_PROXY_TARGET` **al ejecutar el contenedor**. El destino interno debe ser el
alias permanente del backend de producción en la red privada compartida.

1. En la terminal del **frontend** de `test.quillotana.cl`, ejecutar
   `curl -fsS --max-time 5 http://quillotana-api:8000/`. Debe responder
   `{"status":"API funcionando"}`. Si falla, verificar la red `coolify`, el alias
   de la API y el puerto interno antes de cambiar el destino.
2. En Environment Variables del frontend, configurar
   `API_PROXY_TARGET=http://quillotana-api:8000` para producción en **Runtime**.
   Dejar desactivado Buildtime para esta variable y mantener el alias fuera de
   `NEXT_PUBLIC_*`. Dejar `NEXT_PUBLIC_API_NO_PROXY` sin definir o en `0`.
3. Guardar y redesplegar el frontend. Verificar
   `curl -fsS --max-time 5 http://127.0.0.1:3000/api-upstream` en el contenedor
   nuevo y abrir `https://test.quillotana.cl/api-upstream` en el navegador.
   Ambos deben mostrar la misma respuesta de la API. Probar el ingreso y la
   selección de empresa. `/health` solo comprueba el proceso del frontend.

Si falta la variable, se mantiene el destino público anterior, que depende del DNS
externo. Con un destino configurado se hace un solo envío. Si falla, revisar
`[erp:api-upstream]` en los logs del frontend. Los motivos `config`, `dns` y
`connect` generan 503. El tiempo de espera agotado genera 504. Para revertir
la configuración, restaurar el valor anterior de la variable y recrear el contenedor.

## Documentación técnica

- [Análisis técnico frontend](../docs/frontend/ANALISIS_FRONTEND_ERP.md)
- [Inventario de rutas frontend](../docs/frontend/RUTAS_FRONTEND.md)
- [APIs consumidas por frontend](../docs/frontend/APIS_CONSUMIDAS_FRONTEND.md)
- [Limpieza propuesta frontend](../docs/frontend/LIMPIEZA_PROPUESTA_FRONTEND.md)
