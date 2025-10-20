import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Clase de prueba para demostrar el funcionamiento del protocolo de capa de enlace
 */
public class DataLinkLayerTest {
    
    private DataLinkLayer senderLayer;
    private DataLinkLayer receiverLayer;
    private BlockingQueue<byte[]> transmissionChannel;
    private StringBuilder receivedData;
    
    public DataLinkLayerTest() {
        this.senderLayer = new DataLinkLayer();
        this.receiverLayer = new DataLinkLayer();
        this.transmissionChannel = new LinkedBlockingQueue<>();
        this.receivedData = new StringBuilder();
        
        setupLayers();
    }
    
    /**
     * Configura las capas de enlace para simular comunicación
     */
    private void setupLayers() {
        // Configurar capa de enlace del emisor
        senderLayer.setNetworkCallback(new DataLinkLayer.NetworkLayerCallback() {
            @Override
            public void onDataReceived(byte[] data) {
                // No debería recibir datos en el emisor
                System.out.println("ERROR: Emisor recibió datos inesperados");
            }
            
            @Override
            public void onError(String error) {
                System.out.println("Error en emisor: " + error);
            }
        });
        
        senderLayer.setPhysicalCallback(new DataLinkLayer.PhysicalLayerCallback() {
            @Override
            public void sendFrame(byte[] frameData) {
                // Simular transmisión por canal
                try {
                    transmissionChannel.put(frameData);
                    System.out.println("Marco transmitido por canal (tamaño: " + frameData.length + " bytes)");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            
            @Override
            public void onFrameReceived(byte[] frameData) {
                // El emisor no debería recibir marcos
            }
        });
        
        // Configurar capa de enlace del receptor
        receiverLayer.setNetworkCallback(new DataLinkLayer.NetworkLayerCallback() {
            @Override
            public void onDataReceived(byte[] data) {
                String dataStr = new String(data);
                receivedData.append(dataStr);
                System.out.println("Datos recibidos por capa de red: " + dataStr);
            }
            
            @Override
            public void onError(String error) {
                System.out.println("Error en receptor: " + error);
            }
        });
        
        receiverLayer.setPhysicalCallback(new DataLinkLayer.PhysicalLayerCallback() {
            @Override
            public void sendFrame(byte[] frameData) {
                // El receptor envía ACKs/NACKs de vuelta al emisor
                try {
                    transmissionChannel.put(frameData);
                    System.out.println("ACK/NACK transmitido por canal (tamaño: " + frameData.length + " bytes)");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            
            @Override
            public void onFrameReceived(byte[] frameData) {
                // Procesar marco recibido
                receiverLayer.receiveFrame(frameData);
            }
        });
    }
    
    /**
     * Simula la transmisión de datos entre emisor y receptor
     */
    public void simulateTransmission(String message) {
        System.out.println("\n=== INICIANDO TRANSMISIÓN ===");
        System.out.println("Mensaje a transmitir: " + message);
        
        // Limpiar datos recibidos
        receivedData.setLength(0);
        
        // Iniciar hilo para procesar marcos del canal
        Thread channelProcessor = new Thread(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    byte[] frameData = transmissionChannel.poll(100, TimeUnit.MILLISECONDS);
                    if (frameData != null) {
                        System.out.println("Procesando marco del canal (tamaño: " + frameData.length + ")");
                        // Determinar si es un marco de datos o de control basado en el tipo
                        Frame frame = Frame.fromBytes(frameData);
                        if (frame != null) {
                            System.out.println("Marco deserializado: " + frame);
                            if (frame.getFrameType() == Frame.DATA_FRAME) {
                                // Marco de datos -> receptor
                                System.out.println("Enviando marco de datos al receptor");
                                receiverLayer.receiveFrame(frameData);
                            } else {
                                // Marco de control (ACK/NACK) -> emisor
                                System.out.println("Enviando marco de control al emisor");
                                senderLayer.receiveFrame(frameData);
                            }
                        } else {
                            System.out.println("Error: No se pudo deserializar el marco");
                        }
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        
        channelProcessor.start();
        
        // Enviar datos
        byte[] data = message.getBytes();
        senderLayer.sendData(data);
        
        // Esperar a que se complete la transmisión
        try {
            Thread.sleep(3000); // Aumentar tiempo de espera
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // Detener el procesador del canal
        channelProcessor.interrupt();
        
        // Verificar resultado
        String receivedMessage = receivedData.toString();
        System.out.println("\n=== RESULTADO DE LA TRANSMISIÓN ===");
        System.out.println("Mensaje original: " + message);
        System.out.println("Mensaje recibido: " + receivedMessage);
        System.out.println("Transmisión exitosa: " + message.equals(receivedMessage));
        
        // Mostrar estadísticas
        System.out.println("\n=== ESTADÍSTICAS DEL EMISOR ===");
        System.out.println(senderLayer.getStatistics());
        
        System.out.println("\n=== ESTADÍSTICAS DEL RECEPTOR ===");
        System.out.println(receiverLayer.getStatistics());
    }
    
    /**
     * Prueba la detección de errores
     */
    public void testErrorDetection() {
        System.out.println("\n=== PRUEBA DE DETECCIÓN DE ERRORES ===");
        
        // Crear un marco con datos
        Frame frame = new Frame(Frame.DATA_FRAME, 1, "Test data".getBytes());
        byte[] frameData = frame.toBytes();
        
        // Introducir error en el marco
        frameData[frameData.length - 2] = (byte) (frameData[frameData.length - 2] ^ 0xFF);
        
        System.out.println("Marco original válido: " + frame.isChecksumValid());
        
        // Intentar deserializar el marco corrupto
        Frame corruptedFrame = Frame.fromBytes(frameData);
        if (corruptedFrame != null) {
            System.out.println("Marco corrupto detectado: " + !corruptedFrame.isChecksumValid());
        }
    }
    
    /**
     * Prueba el control de flujo
     */
    public void testFlowControl() {
        System.out.println("\n=== PRUEBA DE CONTROL DE FLUJO ===");
        
        // Enviar múltiples mensajes para probar la ventana deslizante
        String[] messages = {
            "Mensaje 1",
            "Mensaje 2", 
            "Mensaje 3",
            "Mensaje 4",
            "Mensaje 5"
        };
        
        for (String message : messages) {
            System.out.println("Enviando: " + message);
            senderLayer.sendData(message.getBytes());
            
            try {
                Thread.sleep(500); // Simular procesamiento
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    /**
     * Ejecuta todas las pruebas
     */
    public void runAllTests() {
        System.out.println("=== PROTOCOLO DE CAPA DE ENLACE DE DATOS ===");
        System.out.println("Implementación con control de errores, flujo y secuencia\n");
        
        // Prueba básica de transmisión
        simulateTransmission("Hola, este es un mensaje de prueba para el protocolo de capa de enlace.");
        
        // Prueba con mensaje más largo
        simulateTransmission("Este es un mensaje más largo que será dividido en múltiples marcos para demostrar el funcionamiento del protocolo de ventana deslizante y control de flujo.");
        
        // Prueba de detección de errores
        testErrorDetection();
        
        // Prueba de control de flujo
        testFlowControl();
        
        System.out.println("\n=== PRUEBAS COMPLETADAS ===");
    }
    
    /**
     * Cierra las capas de enlace
     */
    public void close() {
        senderLayer.close();
        receiverLayer.close();
    }
    
    public static void main(String[] args) {
        DataLinkLayerTest test = new DataLinkLayerTest();
        
        try {
            test.runAllTests();
        } finally {
            test.close();
        }
    }
}

