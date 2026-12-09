# Hoja de ruta y evolución del SDK Python para Linux

Este documento conserva el plan inicial y resume su evolución real según el historial de Git del SDK. El paquete independiente se encuentra actualmente en la versión 0.3.2; las etapas planificadas más abajo describen el alcance original, no trabajo pendiente.

El objetivo es desarrollar un SDK propio para Python 3.12 en Ubuntu 24.04, con raíz en `Python/SDK`. La primera entrega utilizable será una biblioteca que mantenga un agente conectado y permita consultar su estado. DDNS y telemetría durable se incorporarán después, en entregas que se puedan probar por separado. El futuro agente Linux consumirá la biblioteca y se encargará de systemd, las credenciales operativas y la interacción con usuarios.

El referente probado es **Attacus.SDK 1.0.2 para C#**, commit `8726fbafcaa226db5538ac69de7af7a9d822c82a`, con su [OpenAPI 1.0.0](tests/fixtures/openapi.yaml). De ahí se toman los algoritmos, las validaciones, las transacciones y los escenarios que convenga trasladar. Python tendrá su propio código, paquete y pruebas. Cada etapa acreditará su comportamiento en Linux con evidencia propia. El código y la documentación derivados conservarán el aviso de copyright y la [licencia MIT](LICENSE).

## Pruebas de viabilidad de componentes en Ubuntu

| Área | Resultado local y decisión |
| --- | --- |
| DNS y HTTPS | Con Python 3.12.3 y `aiohttp` 3.14.5, un servidor HTTPS de loopback recibió cuatro peticiones en orden IPv4, IPv6, IPv4, IPv6. El resolvedor consultó cada familia del sistema por separado y se conservaron `Host` y SNI. Un nombre de certificado incorrecto falló antes de enviar HTTP. |
| Fallback | Una respuesta IPv6 demorada agotó el presupuesto de la sonda y el siguiente envío IPv4 llegó con el mismo cuerpo byte por byte. Una respuesta `503` entregó `Retry-After` al llamante. La prueba ejercitó el mecanismo de transporte con un orden explícito de intentos. El planificador y la resolución simultánea con una familia bloqueada se comprobarán al integrar el SDK. |
| SQLite | Con SQLite 3.45.1, una escritura en otro hilo esperó a que se liberara un bloqueo sin detener el bucle `asyncio`. Al liberar el bloqueo, la escritura se confirmó. La prueba establece que se puede aislar la espera de disco. La convivencia con los latidos y la recuperación de lotes requieren todavía pruebas del SDK. |
| Contrato y tipos | Hay ocho operaciones HTTP y pruebas C# de sus casos positivos y negativos. Python 3.12 necesita una solución compatible para UUIDv7. Se verificará la representación de números, duraciones y Unicode antes de fijar el codec que usará la telemetría. |

`aiohttp` queda como primera opción de transporte. El resolvedor de POL utilizará consultas `AF_INET` y `AF_INET6` independientes, sin los filtros `AI_ADDRCONFIG` ni `AI_V4MAPPED`. La sesión HTTP de POL abrirá conexiones nuevas para respetar la familia elegida. [Resolución en asyncio](https://docs.python.org/3.12/library/asyncio-eventloop.html#dns) · [Conectores de aiohttp](https://docs.aiohttp.org/en/stable/client_reference.html#tcpconnector) · [UUIDv7 en Python](https://docs.python.org/3.14/library/uuid.html#uuid.uuid7)

## Etapas y entregables

Los rangos son **estimaciones de jornadas de una persona**, con implementación, pruebas y documentación de cada etapa. Sirven para dimensionar el trabajo y se revisarán al cerrar la primera entrega local. La campaña contra Sentinelia, la migración de buffers Windows y el servicio Linux tienen alcance separado.

| Etapa | Trabajo | Estimación |
| --- | --- | --- |
| 0. Proyecto y contrato | Paquete instalable, licencia, fixtures y prueba inicial | 1 jornada |
| 1. Transporte | HTTP común y POL IPv4/IPv6 con TLS | 2–3 jornadas |
| 2. Arranque y estado | Login, configuración inicial, primer latido y `/me` | 2–3 jornadas |
| 3. Ciclo de sesión | Renovación, prioridades, cancelación y recuperación | 3–5 jornadas |
| 4. DDNS | Concesiones e intenciones | 2–3 jornadas |
| 5. Buffer y modelos de telemetría | Codec exacto, catálogo y persistencia offline | 3–5 jornadas |
| 6. Envío durable | Entrega, replay, aceptación parcial y recuperación | 2–4 jornadas |
| 7. Paquete y documentación | Instalación limpia, regresión y guías | 2–3 jornadas |

La **primera entrega local** termina en la etapa 3, tras unas **8–12 jornadas**. El **núcleo completo de las ocho rutas** se estima en **17–27 jornadas**. La etapa 7 deja un artefacto instalable para el futuro agente. La cola genérica del original, independiente del protocolo HTTP, añade **1–2 jornadas** si se incorpora a esa entrega.

Tras cerrar la etapa 7 con la versión 0.1.0, se incorporó una [desviación del roadmap para la salud del agente](#desviación-del-roadmap-salud-del-agente). Las estimaciones de la tabla corresponden al alcance original.

## Fases por etapa

Cada fila es una unidad de trabajo revisable. Se ejecutan en orden dentro de cada etapa y se cierran con la evidencia indicada. Los nombres de archivos propuestos orientan la primera implementación. Las pruebas quedarán dentro de `Python/SDK` y usarán datos sintéticos.

### 0. Proyecto y contrato

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **0.1 Paquete mínimo** | `pyproject.toml`, paquete importable bajo `src/`, prueba de instalación y copia de `LICENSE` con el aviso original. | Se construye un wheel, se instala en un entorno Python 3.12 vacío y se importa desde fuera del árbol de fuentes. |
| **0.2 Contrato local** | `tests/fixtures/openapi.yaml`, identificación del commit de origen y un validador de esquemas para las pruebas. | La copia coincide con el contrato del commit fijado. Una respuesta válida de login pasa y una con un campo obligatorio ausente falla. |
| **0.3 IDs de operación** | Un punto de generación de UUIDv7 compatible con Python 3.12. | Las pruebas verifican versión, variante, timestamp y ausencia de duplicados en una muestra. La función permite fijar el ID en las pruebas de repetición. |

Registrar qué escenarios del inventario C# (`docs/compliance/README.md` del referente) cubre cada grupo de pruebas Python. Si solo se copia un ejemplo o un dato sintético, basta con anotar su origen en el fixture.

### 1. Transporte HTTP y POL

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **1.1 HTTP común** | Adaptador asíncrono con ruta base, plazo, cuerpo en bytes y acceso a estado y cabeceras. Las redirecciones quedan desactivadas. | Un servidor local recibe la petición bajo `/instalacion/api/agentes/v1/`. Un timeout, un fallo de conexión y una respuesta HTTP se distinguen. Una redirección no genera una segunda petición. |
| **1.2 DNS por familia** | Resolvedor del sistema con consultas `AF_INET` y `AF_INET6` concurrentes. | Un resultado IPv4 utilizable sigue disponible aunque falle o se bloquee IPv6, y viceversa. Cancelar la espera devuelve el control al llamante. |
| **1.3 Transporte HTTPS dual** | Conexiones nuevas de POL por la familia preferida, alternada en cada latido. | El servidor de loopback registra IPv4, IPv6, IPv4 e IPv6. Recibe el Host y SNI originales, y un certificado con nombre incorrecto falla antes de HTTP. |
| **1.4 Plazos y fallback** | Plazo total por operación y sonda acotada para la primera familia cuando hay alternativa. | Una conexión o un cuerpo `200` bloqueados provocan fallback dentro del plazo y con bytes idénticos. Un `429` o `503` entrega `Retry-After` sin esperar un cuerpo detenido ni repetir por la otra familia. |

La sonda usa el menor valor entre el presupuesto configurado y un tercio del tiempo disponible, con el mínimo del referente sujeto al plazo total. Las pruebas de red deben usar HTTPS real en loopback. Los fallos de DNS pueden inyectarse de forma controlada. Las pruebas originales se describen en `gates/README.md` del referente.

### 2. Arranque y consulta de estado

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **2.1 Login** | Opciones validadas, URL base y GUID normalizados, identidad de proceso y parser de login. | Con credenciales ficticias, el secreto solo aparece en login. Un GUID o ID de respuesta distinto del enviado impide adoptar el token. |
| **2.2 Configuración inicial y primer latido** | Lectura y aplicación de configuración, contador POL y envío del primer heartbeat. | Se observa el orden login, configuración y heartbeat. Una secuencia confirmada distinta de la enviada no cuenta como latido aceptado. Recrear el cliente conserva boot y secuencia para la misma identidad dentro del proceso. Otro proceso empieza con su propio boot. |
| **2.3 Lectura de estado** | Parser de `GET /me` y ejemplo local que devuelve un snapshot. | Un estado válido conserva los opcionales y un entero mayor de 2⁵³. Una sesión incoherente falla. El resultado público no contiene el token y la consulta no genera por sí sola un latido. |

Al cerrar esta etapa, el ejemplo completa un arranque de punta a punta contra un servidor simulado. El funcionamiento continuo se acredita en la etapa siguiente.

### 3. Ciclo de sesión y recuperación

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **3.1 Reloj y renovación** | Planificador con reloj monotónico inyectable, latidos periódicos y `POST session/refresh`. | Las pruebas avanzan un reloj falso para verificar cuándo toca renovar. Una rotación válida cambia el Bearer y una respuesta incoherente con la sesión anterior conserva el estado previo. |
| **3.2 Repetición y prioridades** | Aplazamiento con backoff y `Retry-After`, configuración en caliente y cola acotada para `/me`. | Ante pérdida de respuesta tras login o refresh, el servidor observa el mismo ID y cuerpo al repetir la operación. Los fallos repetidos de configuración o refresh y las consultas pendientes permiten seguir atendiendo los plazos de control. Un nuevo latido programado avanza la secuencia. |
| **3.3 Autenticación y caducidad** | Recuperación automática de sesión y API para reanudar una autenticación suspendida. | Una sesión vencida provoca login. Una denegación administrativa suspende las peticiones y una credencial corregida permite volver a enviar latidos. |
| **3.4 Exclusión y cierre** | Bloqueo Linux por URL/GUID y cierre de tareas, conexiones y bloqueo local. | Dos procesos prueban la exclusión. Cancelar durante login o con peticiones pendientes libera los recursos y permite iniciar un cliente nuevo. |

**Primera entrega local.** Instalar el wheel y ejecutar el ejemplo hasta comprobar un latido, una renovación, la lectura de estado y un cierre limpio.

### 4. DDNS

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **4.1 Leer concesiones** | `GET /ddns` con modelos de concesión, paginación y control de ciclos. | Se leen una lista vacía y varias páginas. Un cursor repetido termina con un error controlado y una versión superior a 2⁵³ conserva su valor exacto. |
| **4.2 Construir intenciones** | Modelos y validaciones de los modos observado y declarado para A, AAAA, CNAME y MX, incluido Null MX. | Los fixtures cubren las variantes permitidas y rechazan las inválidas antes de HTTP. El cuerpo lleva el ID y la versión esperada que corresponden a la intención. |
| **4.3 Enviar y repetir** | POST de intenciones mediante la cola de aplicación, con interpretación de `200`, `202` y conflictos. | Una pérdida de respuesta repite la misma intención y el servidor simulado registra un solo efecto. Un conflicto de versión llega al consumidor. La aceptación se distingue del estado publicado. |

El servidor simulado ejerce la autoridad sobre cada concesión. Las pruebas se completan sin solicitar cambios en DNS real.

### 5. Buffer offline y codec

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **5.1 Modelos y JSON** | Validadores para los siete tipos contractuales y un codec que preserve números y duraciones exactos. | Se aceptan fixtures con un entero mayor de 2⁵³, una duración de cuatro decimales y caracteres Unicode suplementarios. Se rechazan valores no finitos y tipos o duraciones fuera de contrato. |
| **5.2 Base local** | Esquema SQLite versionado con WAL, `synchronous=FULL`, vínculo URL/GUID y conexión propiedad de un hilo dedicado. | Tras reabrir se leen los mismos datos. Otra identidad o una segunda apertura incompatible reciben un error sin alterar el buffer. |
| **5.3 Ingreso y catálogo** | Encolado transaccional, catálogo de señales y límites de observaciones y bytes UTF-8. | Una señal conserva tipo y unidad. Una observación que excede un límite se rechaza sin expulsar registros ni dejar cambios parciales en el catálogo. |

La primera entrega crea buffers propios. Para acreditar compatibilidad con Windows habría que abrir una copia representativa y completar el reenvío de un lote pendiente preservando sus bytes.

### 6. Envío y recuperación durable

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **6.1 Preparar lote** | Selección por prioridad y FIFO dentro de cada nivel. Reserva transaccional de orden, UUIDv7 y cuerpo antes de enviar. | Tras reiniciar, el lote preparado conserva ID, posiciones y bytes. Una caída dentro de la preparación revierte los cambios incompletos. |
| **6.2 Enviar y repetir** | Evacuación HTTP en el planificador con Bearer vigente y repetición del lote guardado. | El simulador acepta un lote y pierde la respuesta. Tras reconectar o reiniciar, recibe los mismos bytes e ID y registra un solo efecto. |
| **6.3 Confirmar y consultar rechazos** | Confirmación transaccional de aceptadas, rechazos y catálogo. Funciones para listar y retirar un rechazo. | Una respuesta parcial deja los tres estados coherentes. Una respuesta inconsistente no confirma el lote. Retirar un rechazo libera su capacidad. |
| **6.4 Caídas y contención** | Pruebas con procesos hijos y un escritor SQLite externo. | Una caída dentro de la confirmación permite reabrir y repetir sin una confirmación parcial fantasma. Mientras la escritura está bloqueada, el servidor sigue recibiendo latidos. |

Usar como referencia los puntos de interrupción del informe de resiliencia del C# (`docs/resilience/closure.md` del referente).

### 7. Entrega del SDK

| Fase | Entregable | Se cierra cuando |
| --- | --- | --- |
| **7.1 Regresión de contrato** | Matriz Python con resultados de las ocho operaciones y de los escenarios de TLS, cancelación y persistencia. | Cada ruta tiene casos positivos y de rechazo. Los escenarios de cancelación y recuperación se comprueban donde aplique. Todo se ejecuta en Ubuntu con credenciales ficticias. |
| **7.2 Guías propias** | README, guía de primeros pasos, referencia de API y notas de operación dentro de `Python/SDK`. | Los ejemplos funcionan desde una instalación limpia. Las guías describen las garantías comprobadas y el alcance de almacenamiento y cola genérica. |
| **7.3 Artefactos** | Wheel, distribución fuente y notas de versión. | El wheel se instala en un entorno vacío y el ejemplo local funciona desde fuera del checkout. La distribución fuente permite reconstruir el wheel. |

Aprovechar la estructura del README original y de las guías de integración y operación del referente. Si se hace una campaña real, empezar con una identidad de laboratorio para sesión, `/me` y latidos. Ingesta y cambios DNS tienen sus propios datos y concesiones.

## Hitos completados

El historial del repositorio registra estos hitos de implementación:

| Fecha | Hito |
| --- | --- |
| Desconocida | Se inicializó el SDK Linux como paquete Python independiente, con contrato OpenAPI, transporte, sesión de agente, DDNS, telemetría y buffer SQLite. |
| Desconocida | Se añadieron recibos durables y contadores para productores locales de telemetría. |
| Desconocida | Se incorporó `AgentClient.probe_connection()` para validar conectividad durante el aprovisionamiento sin iniciar latidos ni entrega. |
| 2026-11-21 | `LocalObservation` incorporó `detail` y `metadata` opcionales, preservados en el buffer y en las repeticiones. |

La evolución publicada está detallada por versión en [CHANGELOG.md](CHANGELOG.md). La suite local actual cubre contrato, transporte IPv4/IPv6, sesión, DDNS, telemetría y recuperación SQLite; no requiere una cuenta activa.

## Evolución posterior a 0.2.0

La señal de salud del agente introducida en 0.2.0 fue el inicio de una serie de mejoras de operación y telemetría durable. El estado actual llega a 0.3.2:

| Versión | Hito |
| --- | --- |
| 0.2.0 | Añadió `agent/statusAgent`, publicado por la sesión activa y fuera de SQLite. La aplicación informa su estado con `ServiceHealth`; la telemetría genérica no puede escribir la señal reservada. |
| 0.2.1 | Añadió vigilancia de operaciones SQLite, una escritura periódica de comprobación en WAL y recuperación explícita tras fallos de almacenamiento. Un fallo detectado mantiene la salud en `false` mientras el plano de control sigue operativo. |
| 0.2.2 | Añadió recibos transaccionales con `observation_id`, para que un productor pueda reintentar un alta cuyo resultado local se perdió sin duplicar la observación. |
| 0.3.0 | Añadió ingreso local autenticado para productores Unix, conservación de tiempos efectivos, caducidad de recibos y contadores de entrega. El esquema SQLite 4 preserva colas y lotes preparados anteriores. |
| 0.3.1 | Añadió `AgentClient.probe_connection()` para validar autenticación y configuración durante el aprovisionamiento sin iniciar latidos ni publicar salud. |
| 0.3.2 | Añadió `detail` y `metadata` opcionales por observación, preservados en almacenamiento, entrega y reintentos. |

## Preparación de la primera publicación pública

La publicación se prepara como un proyecto independiente bajo MIT, conservando la versión funcional 0.3.2. La copia pública tiene historial Git propio. Se excluyó evidencia de campañas reales y se retiraron de la guía de verificación nombres de infraestructura y resultados operativos. La rama `main` conserva únicamente el commit automático inicial de GitHub y el commit inicial del SDK; el historial del repositorio de desarrollo no se incorpora.

La suite se ejecutó en Python 3.14: 84 pruebas pasaron después de añadir `localhost` a las entradas IPv4 e IPv6 de `/etc/hosts` del entorno de laboratorio. Python 3.12 sigue pendiente de validación en la copia pública. El push inicial se completó después de integrar el commit automático del remoto; las correcciones posteriores de documentación e historial deben publicarse desde `main`.

## Primeros cambios

**Etapa 0 completada.** `attacus-sdk` `0.1.0.dev0` se construyó como wheel y se instaló e importó desde fuera del árbol de fuentes con Python 3.12. El wheel lleva el aviso MIT. Las cinco pruebas pasaron contra el paquete instalado y cubren la huella de OpenAPI, una respuesta de login válida, una respuesta incompleta y la generación de UUIDv7.

Para repetir la batería en un entorno Python 3.12, desde `Python/SDK`:

```sh
python -m pip install '.[test]'
python -m unittest discover -s tests -v
```

**Fase 1.1 completada.** El adaptador HTTP conserva la ruta de instalación y los bytes enviados, aplica un plazo que incluye la lectura del cuerpo y devuelve los estados HTTP al llamante. Las pruebas locales distinguen timeout, conexión rechazada y respuesta `503` con `Retry-After`. También comprueban que una redirección no genera una segunda petición. Pasaron las diez pruebas contra el wheel instalado en un entorno limpio.

**Fases 1.2–1.4 completadas.** Se comprobaron consultas DNS concurrentes, alternancia HTTPS, SNI, rechazo de certificado, fallback con bytes idénticos y entrega de `Retry-After` sin repetir por la otra familia.

**Etapas 2–3 completadas.** La primera entrega local cubre arranque, renovación, bloqueo, cierre y recuperación. Desde el wheel instalado se verificaron login, configuración, un latido aceptado y `/me` en Sentinelia real.

**Etapas 4–6 completadas.** DDNS y telemetría se verificaron con los casos de [la matriz de pruebas](docs/verification.md). El wheel también pasó la lectura DDNS real. Las intenciones y la ingesta se probaron contra un servidor local con fallos deliberados. Las pruebas SQLite interrumpieron procesos hijos dentro de las transacciones y confirmaron que el bloqueo de una escritura no interrumpe los latidos.

**Etapa 7 completada.** La entrega `0.1.0` incluye wheel y distribución fuente MIT. Las 61 pruebas pasaron contra el wheel instalado, con los tests extraídos de la distribución fuente. El paquete incluye sus propias [guías](README.md). La cuenta, el servicio Linux, la migración de buffers Windows y la cola genérica mantienen su alcance separado.

## Desviación del roadmap. Salud del agente

**Implementada después de la etapa 7** en las versiones 0.2.0 y 0.2.1 para cubrir un fallo parcial en Linux. Un disco puede degradarse de forma progresiva o sufrir un fallo repentino. El proceso y la red pueden seguir funcionando aunque fallen accesos al volumen raíz, al de SQLite o al de otra dependencia. Según dónde falle el acceso, el componente encargado de generar una observación puede quedarse bloqueado o terminar antes de entregarla a SQLite, que es el buffer de salida. La cola puede parecer vacía, el último informe positivo puede seguir vigente y Sentinelia puede seguir recibiendo POL.

La fase 6.4 cubría la contención de SQLite y la recuperación de lotes. Aquí también importa el silencio **antes del encolado**. En la comparación con el agente Windows, el escenario de referencia era una caída completa del sistema operativo, que interrumpe los POL y se detecta por su caducidad. El fallo parcial que motivó esta señal en Linux puede mantener esos latidos.

**Por qué se adelantó al SDK.** El SDK posee la sesión que sigue operativa y puede usarla para comunicar que el servicio está degradado. La publicación en memoria evita que el aviso dependa del productor de telemetría o del buffer de salida. El SDK fuerza `false` cuando detecta un fallo en su propio almacenamiento, incluso con la cola vacía. El futuro servicio podrá reportar `false` ante fallos en otros volúmenes o dependencias. Si deja de renovar su informe positivo, este caduca.

| Versión | Trabajo incorporado y evidencia |
| --- | --- |
| 0.2.0 | Añadió el booleano reservado `agent/statusAgent`, publicado sin pasar por SQLite. La aplicación comunica su salud mediante un `ServiceHealth` privado. Los consumidores del futuro contrato leen el resultado. Sentinelia aceptó la secuencia `false → true → false` en la prueba sin SQLite. |
| 0.2.1 | Añadió un plazo independiente para operaciones SQLite y una escritura periódica en el WAL, incluso con la cola vacía. Un fallo grave mantiene `false` hasta reabrir y validar el buffer. Las pruebas locales inyectaron un error y un cuelgue en `fdatasync`. En ambos casos se publicó `false` y continuaron `/me` y los latidos. |

La sonda añade una escritura periódica y una migración al esquema 2. Se verificó que conserva los lotes pendientes con el mismo ID y los mismos bytes. El archivo migrado requiere el SDK 0.2.1 o posterior. Las comprobaciones del montaje raíz, SMART y otras dependencias, junto con el contrato público, corresponden al futuro servicio Linux. Si el proceso o la red dejan de funcionar, el consumidor detecta la pérdida por la caducidad de la última muestra. [Operación y recuperación](docs/operations.md#storage-failures-and-degraded-operation) · [Evidencia y reproducción](docs/verification.md#sqlite-failure-injection-in-021)

## Estado actual de la hoja de ruta

La implementación continuó después de la versión 0.2.0 y llegó a la **0.3.2**. El historial de versiones es:

| Versión | Hito |
| --- | --- |
| 0.2.0 | Señal reservada `agent/statusAgent`, publicada por la sesión viva y separada de SQLite. |
| 0.2.1 | Detección de fallos y bloqueos SQLite, sonda periódica de WAL y recuperación verificada del buffer. |
| 0.2.2 | Recibos transaccionales con `observation_id` para reintentos sin duplicados. |
| 0.3.0 | Ingreso local de productores Unix, tiempos efectivos durables, expiración de recibos y contadores de entrega; esquema SQLite 4. |
| 0.3.1 | `AgentClient.probe_connection()` para validar el acceso durante el aprovisionamiento sin iniciar latidos ni entrega. |
| 0.3.2 | Campos opcionales `detail` y `metadata` por observación, preservados en el buffer y en los reintentos. |

La primera publicación pública conserva la versión funcional 0.3.2 en un repositorio independiente bajo MIT. El SDK funciona en Python 3.12 sobre Ubuntu 24.04 y en Python 3.14, donde las 84 pruebas pasaron. Para esa ejecución se corrigió la resolución local de `localhost` en `/etc/hosts`, que antes no asociaba ese nombre con `::1`.

Los detalles de cada versión están en [CHANGELOG.md](CHANGELOG.md). La cobertura y sus límites están en [docs/verification.md](docs/verification.md). Este documento queda como registro del plan original y de su evolución; no representa funcionalidades pendientes de las etapas 0–7.
