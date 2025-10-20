# Protocolo de Capa de Enlace de Datos

Este proyecto implementa un protocolo completo de capa de enlace de datos en Java, que proporciona servicios de transferencia de datos confiable entre dos nodos de red.

## Características Implementadas

### 1. Enmarcado (Framing)

- **Delimitadores de marco**: Uso de flags (0x7E) para marcar inicio y fin de marcos
- **Escape de caracteres**: Caracteres especiales son escapados para evitar conflictos
- **Detección de límites**: Reconocimiento automático de inicio y fin de marcos

### 2. Control de Errores

- **Checksum**: Verificación de integridad usando suma de verificación de 16 bits
- **Detección de marcos corruptos**: Identificación automática de errores de transmisión
- **Retransmisión**: Reenvío automático de marcos con errores o perdidos

### 3. Control de Flujo

- **Ventana deslizante**: Control de flujo con ventana de tamaño configurable
- **Numeración de secuencia**: Marcos numerados para control de orden
- **ACK/NACK**: Reconocimientos positivos y negativos

### 4. Servicios a la Capa de Red

- **Transferencia de datos**: Envío confiable de datos entre nodos
- **División en marcos**: Datos grandes se dividen automáticamente
- **Reensamblaje**: Reconstrucción de datos originales en el receptor

## Estructura del Proyecto

### Clases Principales

#### `Frame.java`

Representa un marco de datos con:

- Tipo de marco (DATA, ACK, NACK)
- Número de secuencia
- Datos del marco
- Checksum para verificación
- Métodos de serialización/deserialización

#### `DataLinkLayer.java`

Implementa la lógica principal del protocolo:

- Gestión de estados del protocolo
- Control de ventana deslizante
- Manejo de timeouts y reintentos
- Comunicación con capas superior e inferior

#### `DataLinkLayerTest.java`

Clase de prueba que demuestra:

- Transmisión básica de datos
- Detección de errores
- Control de flujo
- Estadísticas del protocolo

#### `NetworkSimulator.java`

Simulador de red que incluye:

- Múltiples nodos de red
- Simulación de errores y pérdidas
- Conversaciones entre nodos
- Pruebas de robustez

## Cómo Ejecutar

### Prueba Básica

```bash
javac *.java
java DataLinkLayerTest
```

### Simulador de Red

```bash
javac *.java
java NetworkSimulator
```

## Configuración del Protocolo

### Parámetros Ajustables

- `WINDOW_SIZE`: Tamaño de la ventana deslizante (default: 4)
- `MAX_FRAME_SIZE`: Tamaño máximo de marco (default: 1024 bytes)
- `TIMEOUT_MS`: Timeout para reenvío (default: 5000 ms)
- `MAX_RETRIES`: Máximo número de reintentos (default: 3)

### Características del Protocolo

- **Ventana deslizante**: Control de flujo con ventana de tamaño 4
- **Timeouts**: Reenvío automático después de 5 segundos
- **Checksum**: Verificación de integridad de 16 bits
- **Secuencia circular**: Numeración de 0 a 255

## Ejemplos de Uso

### Transmisión Simple

```java
DataLinkLayer sender = new DataLinkLayer();
DataLinkLayer receiver = new DataLinkLayer();

// Configurar callbacks
sender.setNetworkCallback(/* callback de capa de red */);
sender.setPhysicalCallback(/* callback de capa física */);

// Enviar datos
String message = "Hola, mundo!";
sender.sendData(message.getBytes());
```

### Manejo de Errores

El protocolo maneja automáticamente:

- Marcos corruptos (detectados por checksum)
- Marcos perdidos (detectados por timeout)
- Marcos fuera de secuencia (detectados por numeración)
- Reenvío automático de marcos con errores

## Estadísticas del Protocolo

El protocolo proporciona estadísticas en tiempo real:

- Marcos enviados
- Marcos recibidos
- Marcos retransmitidos
- Errores detectados
- Marcos pendientes de confirmación

## Arquitectura del Protocolo

```
┌─────────────────┐    ┌─────────────────┐
│   Capa de Red   │    │   Capa de Red   │
└─────────────────┘    └─────────────────┘
         │                       │
┌─────────────────┐    ┌─────────────────┐
│ Capa de Enlace  │◄──►│ Capa de Enlace  │
│   (Emisor)      │    │  (Receptor)      │
└─────────────────┘    └─────────────────┘
         │                       │
┌─────────────────┐    ┌─────────────────┐
│ Capa Física     │◄──►│ Capa Física     │
│   (Canal)       │    │   (Canal)       │
└─────────────────┘    └─────────────────┘
```

## Características Técnicas

### Formato de Marco

```
[FLAG][TYPE][SEQ][CHECKSUM][DATA][FLAG]
 1B    1B    4B     2B      N     1B
```

### Tipos de Marco

- `DATA_FRAME (0)`: Marco de datos
- `ACK_FRAME (1)`: Acuse de recibo positivo
- `NACK_FRAME (2)`: Acuse de recibo negativo

### Estados del Protocolo

- `IDLE`: Estado inactivo
- `SENDING`: Enviando marcos
- `WAITING_ACK`: Esperando confirmación
- `RECEIVING`: Recibiendo marcos

## Conclusión

Este protocolo de capa de enlace proporciona una base sólida para la comunicación confiable entre nodos de red, implementando todas las funcionalidades requeridas: enmarcado, control de errores, control de flujo y servicios de transferencia de datos para la capa de red.

