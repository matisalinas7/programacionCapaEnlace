import java.util.concurrent.*;
import java.util.Random;

/**
 * Simulador de red que demuestra el uso del protocolo de capa de enlace
 * en un escenario con múltiples nodos y condiciones de red variables
 */
public class NetworkSimulator {
    
    private static final int NUM_NODES = 3;
    private static final double ERROR_RATE = 0.1;  // 10% de probabilidad de error
    private static final double LOSS_RATE = 0.05;  // 5% de probabilidad de pérdida
    
    private DataLinkLayer[] nodes;
    private ExecutorService executor;
    private Random random;
    
    public NetworkSimulator() {
        this.nodes = new DataLinkLayer[NUM_NODES];
        this.executor = Executors.newFixedThreadPool(NUM_NODES + 1);
        this.random = new Random();
        
        initializeNodes();
    }
    
    /**
     * Inicializa los nodos de la red
     */
    private void initializeNodes() {
        for (int i = 0; i < NUM_NODES; i++) {
            nodes[i] = new DataLinkLayer();
            final int nodeId = i;
            
            // Configurar callback de capa de red
            nodes[i].setNetworkCallback(new DataLinkLayer.NetworkLayerCallback() {
                @Override
                public void onDataReceived(byte[] data) {
                    String message = new String(data);
                    System.out.println("Nodo " + nodeId + " recibió: " + message);
                    
                    // Reenviar mensaje a otros nodos (simulando routing)
                    forwardMessage(nodeId, message);
                }
                
                @Override
                public void onError(String error) {
                    System.out.println("Error en nodo " + nodeId + ": " + error);
                }
            });
            
            // Configurar callback de capa física
            nodes[i].setPhysicalCallback(new DataLinkLayer.PhysicalLayerCallback() {
                @Override
                public void sendFrame(byte[] frameData) {
                    // Simular transmisión con posibles errores y pérdidas
                    if (random.nextDouble() > LOSS_RATE) {
                        // Marco no se pierde, pero puede corromperse
                        if (random.nextDouble() < ERROR_RATE) {
                            // Introducir error aleatorio
                            int errorPosition = random.nextInt(frameData.length);
                            frameData[errorPosition] = (byte) (frameData[errorPosition] ^ 0xFF);
                        }
                        
                        // Enviar a todos los otros nodos
                        for (int j = 0; j < NUM_NODES; j++) {
                            if (j != nodeId) {
                                final int targetNode = j;
                                executor.submit(() -> {
                                    try {
                                        Thread.sleep(random.nextInt(100)); // Simular latencia
                                        nodes[targetNode].receiveFrame(frameData);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                });
                            }
                        }
                    } else {
                        System.out.println("Marco perdido en transmisión desde nodo " + nodeId);
                    }
                }
                
                @Override
                public void onFrameReceived(byte[] frameData) {
                    // No se usa en esta implementación
                }
            });
        }
    }
    
    /**
     * Reenvía un mensaje a otros nodos
     */
    private void forwardMessage(int fromNode, String message) {
        for (int i = 0; i < NUM_NODES; i++) {
            if (i != fromNode) {
                String forwardedMessage = "Nodo " + fromNode + " -> Nodo " + i + ": " + message;
                nodes[i].sendData(forwardedMessage.getBytes());
            }
        }
    }
    
    /**
     * Envía un mensaje desde un nodo específico
     */
    public void sendMessage(int fromNode, String message) {
        if (fromNode >= 0 && fromNode < NUM_NODES) {
            System.out.println("Enviando desde nodo " + fromNode + ": " + message);
            nodes[fromNode].sendData(message.getBytes());
        }
    }
    
    /**
     * Simula una conversación entre nodos
     */
    public void simulateConversation() {
        System.out.println("=== SIMULACIÓN DE CONVERSACIÓN ENTRE NODOS ===");
        
        // Mensaje inicial desde nodo 0
        sendMessage(0, "Hola, soy el nodo 0. ¿Cómo están los otros nodos?");
        
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // Respuesta desde nodo 1
        sendMessage(1, "Hola nodo 0, soy el nodo 1. Todo bien por aquí.");
        
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // Respuesta desde nodo 2
        sendMessage(2, "Nodo 2 aquí, también funcionando correctamente.");
        
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // Mensaje de confirmación
        sendMessage(0, "Excelente, todos los nodos están comunicándose correctamente.");
    }
    
    /**
     * Prueba la robustez del protocolo bajo condiciones adversas
     */
    public void testRobustness() {
        System.out.println("\n=== PRUEBA DE ROBUSTEZ ===");
        System.out.println("Tasa de error: " + (ERROR_RATE * 100) + "%");
        System.out.println("Tasa de pérdida: " + (LOSS_RATE * 100) + "%");
        
        // Enviar múltiples mensajes para probar la robustez
        String[] testMessages = {
            "Mensaje de prueba 1",
            "Mensaje de prueba 2", 
            "Mensaje de prueba 3",
            "Mensaje de prueba 4",
            "Mensaje de prueba 5"
        };
        
        for (String message : testMessages) {
            sendMessage(0, message);
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    /**
     * Muestra estadísticas de todos los nodos
     */
    public void showStatistics() {
        System.out.println("\n=== ESTADÍSTICAS DE LA RED ===");
        for (int i = 0; i < NUM_NODES; i++) {
            System.out.println("--- Nodo " + i + " ---");
            System.out.println(nodes[i].getStatistics());
            System.out.println();
        }
    }
    
    /**
     * Cierra el simulador y libera recursos
     */
    public void close() {
        for (DataLinkLayer node : nodes) {
            node.close();
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
        }
    }
    
    public static void main(String[] args) {
        NetworkSimulator simulator = new NetworkSimulator();
        
        try {
            // Simular conversación
            simulator.simulateConversation();
            
            // Probar robustez
            simulator.testRobustness();
            
            // Mostrar estadísticas
            simulator.showStatistics();
            
        } finally {
            simulator.close();
        }
    }
}
