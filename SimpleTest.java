/**
 * Prueba simplificada para diagnosticar problemas en el protocolo
 */
public class SimpleTest {
    
    public static void main(String[] args) {
        System.out.println("=== PRUEBA SIMPLIFICADA DEL PROTOCOLO ===");
        
        // Crear un marco simple
        Frame frame = new Frame(Frame.DATA_FRAME, 0, "Hola".getBytes());
        System.out.println("Marco creado: " + frame);
        System.out.println("Checksum válido: " + frame.isChecksumValid());
        
        // Serializar y deserializar
        byte[] frameData = frame.toBytes();
        System.out.println("Marco serializado (tamaño: " + frameData.length + ")");
        
        Frame deserializedFrame = Frame.fromBytes(frameData);
        if (deserializedFrame != null) {
            System.out.println("Marco deserializado: " + deserializedFrame);
            System.out.println("Checksum después de deserialización: " + deserializedFrame.isChecksumValid());
            System.out.println("Datos: " + new String(deserializedFrame.getData()));
        } else {
            System.out.println("ERROR: No se pudo deserializar el marco");
        }
        
        // Probar con marco de control
        Frame ackFrame = new Frame(Frame.ACK_FRAME, 0);
        System.out.println("\nMarco ACK creado: " + ackFrame);
        
        byte[] ackData = ackFrame.toBytes();
        System.out.println("ACK serializado (tamaño: " + ackData.length + ")");
        
        Frame deserializedAck = Frame.fromBytes(ackData);
        if (deserializedAck != null) {
            System.out.println("ACK deserializado: " + deserializedAck);
        } else {
            System.out.println("ERROR: No se pudo deserializar el ACK");
        }
    }
}
