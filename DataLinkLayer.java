import java.util.*;
import java.util.concurrent.*;

/**
 * Implementación de la capa de enlace de datos
 * Proporciona servicios de transferencia de datos, enmarcado, control de errores y control de flujo
 */
public class DataLinkLayer {
    
    // Configuración del protocolo
    private static final int WINDOW_SIZE = 4;           // Tamaño de ventana deslizante
    private static final int MAX_FRAME_SIZE = 1024;      // Tamaño máximo de marco
    private static final int TIMEOUT_MS = 5000;         // Timeout para reenvío
    
    // Estados del protocolo
    private enum State {
        IDLE,           // Estado inactivo
        SENDING,        // Enviando marcos
        WAITING_ACK,    // Esperando acuse de recibo
        RECEIVING       // Recibiendo marcos
    }
    
    // Variables de estado
    private State currentState;
    private int nextSequenceNumber;
    private int expectedSequenceNumber;
    private Map<Integer, Frame> sentFrames;      // Marcos enviados pendientes de ACK
    private Map<Integer, Frame> receivedFrames;  // Marcos recibidos
    private Queue<Frame> frameQueue;             // Cola de marcos para envío
    private ScheduledExecutorService scheduler;
    private Map<Integer, ScheduledFuture<?>> timeouts;
    
    // Callbacks para comunicación con capas superior e inferior
    private NetworkLayerCallback networkCallback;
    private PhysicalLayerCallback physicalCallback;
    
    // Estadísticas
    private int framesSent;
    private int framesReceived;
    private int framesRetransmitted;
    private int errorsDetected;
    
    /**
     * Constructor
     */
    public DataLinkLayer() {
        this.currentState = State.IDLE;
        this.nextSequenceNumber = 0;
        this.expectedSequenceNumber = 0;
        this.sentFrames = new ConcurrentHashMap<>();
        this.receivedFrames = new ConcurrentHashMap<>();
        this.frameQueue = new ConcurrentLinkedQueue<>();
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.timeouts = new ConcurrentHashMap<>();
        this.framesSent = 0;
        this.framesReceived = 0;
        this.framesRetransmitted = 0;
        this.errorsDetected = 0;
    }
    
    /**
     * Interfaz para comunicación con la capa de red
     */
    public interface NetworkLayerCallback {
        void onDataReceived(byte[] data);
        void onError(String error);
    }
    
    /**
     * Interfaz para comunicación con la capa física
     */
    public interface PhysicalLayerCallback {
        void sendFrame(byte[] frameData);
        void onFrameReceived(byte[] frameData);
    }
    
    /**
     * Establece el callback de la capa de red
     */
    public void setNetworkCallback(NetworkLayerCallback callback) {
        this.networkCallback = callback;
    }
    
    /**
     * Establece el callback de la capa física
     */
    public void setPhysicalCallback(PhysicalLayerCallback callback) {
        this.physicalCallback = callback;
    }
    
    /**
     * Envía datos desde la capa de red
     */
    public void sendData(byte[] data) {
        if (data == null || data.length == 0) {
            return;
        }
        
        // Dividir datos en marcos
        List<Frame> frames = createFrames(data);
        
        // Agregar marcos a la cola de envío
        for (Frame frame : frames) {
            frameQueue.offer(frame);
        }
        
        // Procesar cola si estamos en estado IDLE
        if (currentState == State.IDLE) {
            processSendQueue();
        }
    }
    
    /**
     * Divide los datos en marcos de tamaño apropiado
     */
    private List<Frame> createFrames(byte[] data) {
        List<Frame> frames = new ArrayList<>();
        int offset = 0;
        
        while (offset < data.length) {
            int frameDataSize = Math.min(MAX_FRAME_SIZE - 20, data.length - offset); // -20 para headers
            byte[] frameData = Arrays.copyOfRange(data, offset, offset + frameDataSize);
            
            Frame frame = new Frame(Frame.DATA_FRAME, nextSequenceNumber, frameData);
            frames.add(frame);
            
            offset += frameDataSize;
            nextSequenceNumber = (nextSequenceNumber + 1) % 256; // Secuencia circular
        }
        
        return frames;
    }
    
    /**
     * Procesa la cola de envío
     */
    private void processSendQueue() {
        if (frameQueue.isEmpty() || currentState != State.IDLE) {
            return;
        }
        
        currentState = State.SENDING;
        
        // Enviar marcos hasta llenar la ventana
        int framesInWindow = 0;
        while (!frameQueue.isEmpty() && framesInWindow < WINDOW_SIZE) {
            Frame frame = frameQueue.poll();
            sendFrame(frame);
            framesInWindow++;
        }
        
        if (framesInWindow > 0) {
            currentState = State.WAITING_ACK;
        } else {
            currentState = State.IDLE;
        }
    }
    
    /**
     * Envía un marco individual
     */
    private void sendFrame(Frame frame) {
        if (physicalCallback == null) {
            return;
        }
        
        byte[] frameData = frame.toBytes();
        physicalCallback.sendFrame(frameData);
        
        // Guardar marco para posible reenvío
        sentFrames.put(frame.getSequenceNumber(), frame);
        
        // Programar timeout
        scheduleTimeout(frame.getSequenceNumber());
        
        framesSent++;
        System.out.println("Enviado: " + frame);
    }
    
    /**
     * Programa un timeout para un marco
     */
    private void scheduleTimeout(int sequenceNumber) {
        ScheduledFuture<?> timeout = scheduler.schedule(() -> {
            handleTimeout(sequenceNumber);
        }, TIMEOUT_MS, TimeUnit.MILLISECONDS);
        
        timeouts.put(sequenceNumber, timeout);
    }
    
    /**
     * Maneja el timeout de un marco
     */
    private void handleTimeout(int sequenceNumber) {
        Frame frame = sentFrames.get(sequenceNumber);
        if (frame != null) {
            System.out.println("Timeout para marco " + sequenceNumber + ", reenviando...");
            sendFrame(frame);
            framesRetransmitted++;
        }
    }
    
    /**
     * Recibe un marco desde la capa física
     */
    public void receiveFrame(byte[] frameData) {
        Frame frame = Frame.fromBytes(frameData);
        if (frame == null) {
            System.out.println("Error: No se pudo deserializar el marco");
            errorsDetected++;
            return;
        }
        
        // Verificar checksum
        if (!frame.isChecksumValid()) {
            System.out.println("Error: Checksum inválido en marco " + frame.getSequenceNumber());
            errorsDetected++;
            sendNack(frame.getSequenceNumber());
            return;
        }
        
        handleReceivedFrame(frame);
    }
    
    /**
     * Maneja un marco recibido
     */
    private void handleReceivedFrame(Frame frame) {
        int sequenceNumber = frame.getSequenceNumber();
        
        switch (frame.getFrameType()) {
            case Frame.DATA_FRAME:
                handleDataFrame(frame);
                break;
            case Frame.ACK_FRAME:
                handleAckFrame(sequenceNumber);
                break;
            case Frame.NACK_FRAME:
                handleNackFrame(sequenceNumber);
                break;
        }
    }
    
    /**
     * Maneja un marco de datos recibido
     */
    private void handleDataFrame(Frame frame) {
        int sequenceNumber = frame.getSequenceNumber();
        
        // Verificar si es el marco esperado
        if (sequenceNumber == expectedSequenceNumber) {
            // Marco correcto, enviar ACK
            receivedFrames.put(sequenceNumber, frame);
            sendAck(sequenceNumber);
            expectedSequenceNumber = (expectedSequenceNumber + 1) % 256;
            framesReceived++;
            
            // Entregar datos a la capa de red
            if (networkCallback != null) {
                networkCallback.onDataReceived(frame.getData());
            }
            
            System.out.println("Recibido y procesado: " + frame);
        } else {
            // Marco fuera de secuencia, enviar NACK
            System.out.println("Marco fuera de secuencia. Esperado: " + expectedSequenceNumber + 
                             ", Recibido: " + sequenceNumber);
            sendNack(sequenceNumber);
        }
    }
    
    /**
     * Maneja un ACK recibido
     */
    private void handleAckFrame(int sequenceNumber) {
        // Cancelar timeout
        ScheduledFuture<?> timeout = timeouts.remove(sequenceNumber);
        if (timeout != null) {
            timeout.cancel(false);
        }
        
        // Remover marco de la lista de pendientes
        sentFrames.remove(sequenceNumber);
        
        System.out.println("ACK recibido para marco " + sequenceNumber);
        
        // Continuar enviando si hay marcos en cola
        if (!frameQueue.isEmpty()) {
            processSendQueue();
        } else if (sentFrames.isEmpty()) {
            currentState = State.IDLE;
        }
    }
    
    /**
     * Maneja un NACK recibido
     */
    private void handleNackFrame(int sequenceNumber) {
        Frame frame = sentFrames.get(sequenceNumber);
        if (frame != null) {
            System.out.println("NACK recibido para marco " + sequenceNumber + ", reenviando...");
            sendFrame(frame);
            framesRetransmitted++;
        }
    }
    
    /**
     * Envía un ACK
     */
    private void sendAck(int sequenceNumber) {
        Frame ackFrame = new Frame(Frame.ACK_FRAME, sequenceNumber);
        sendControlFrame(ackFrame);
    }
    
    /**
     * Envía un NACK
     */
    private void sendNack(int sequenceNumber) {
        Frame nackFrame = new Frame(Frame.NACK_FRAME, sequenceNumber);
        sendControlFrame(nackFrame);
    }
    
    /**
     * Envía un marco de control
     */
    private void sendControlFrame(Frame frame) {
        if (physicalCallback != null) {
            byte[] frameData = frame.toBytes();
            physicalCallback.sendFrame(frameData);
            System.out.println("Enviado marco de control: " + frame);
        }
    }
    
    /**
     * Obtiene estadísticas del protocolo
     */
    public String getStatistics() {
        return String.format(
            "Estadísticas del protocolo:\n" +
            "- Marcos enviados: %d\n" +
            "- Marcos recibidos: %d\n" +
            "- Marcos retransmitidos: %d\n" +
            "- Errores detectados: %d\n" +
            "- Marcos pendientes: %d",
            framesSent, framesReceived, framesRetransmitted, 
            errorsDetected, sentFrames.size()
        );
    }
    
    /**
     * Cierra la capa de enlace y libera recursos
     */
    public void close() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
        }
    }
}
