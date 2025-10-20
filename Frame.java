/**
 * Clase que representa un marco de datos en la capa de enlace
 * Contiene los datos, información de control y verificación de errores
 */
public class Frame {
    // Tipos de marco
    public static final int DATA_FRAME = 0;
    public static final int ACK_FRAME = 1;
    public static final int NACK_FRAME = 2;
    
    // Campos del marco
    private int frameType;           // Tipo de marco (DATA, ACK, NACK)
    private int sequenceNumber;      // Número de secuencia
    private byte[] data;             // Datos del marco
    private int checksum;            // Checksum para detección de errores
    private int frameSize;           // Tamaño del marco
    
    // Delimitadores de marco
    private static final byte FLAG = (byte) 0x7E;  // 01111110
    private static final byte ESCAPE = (byte) 0x7D; // 01111101
    
    /**
     * Constructor para marco de datos
     */
    public Frame(int frameType, int sequenceNumber, byte[] data) {
        this.frameType = frameType;
        this.sequenceNumber = sequenceNumber;
        this.data = data != null ? data.clone() : new byte[0];
        this.checksum = calculateChecksum();
        this.frameSize = calculateFrameSize();
    }
    
    /**
     * Constructor para marco de control (ACK/NACK)
     */
    public Frame(int frameType, int sequenceNumber) {
        this(frameType, sequenceNumber, new byte[0]);
    }
    
    /**
     * Calcula el checksum del marco usando suma de verificación
     */
    private int calculateChecksum() {
        int sum = frameType + sequenceNumber;
        for (byte b : data) {
            sum += (b & 0xFF);
        }
        return sum & 0xFFFF; // Mantener solo 16 bits
    }
    
    /**
     * Verifica si el checksum del marco es correcto
     */
    public boolean isChecksumValid() {
        return calculateChecksum() == this.checksum;
    }
    
    /**
     * Calcula el tamaño total del marco
     */
    private int calculateFrameSize() {
        int size = 1 + 1 + 4 + 2 + 1; // flag + type + seq + checksum + flag
        // Agregar tamaño de datos con posibles escapes
        for (byte b : data) {
            if (b == FLAG || b == ESCAPE) {
                size += 2; // escape + byte escapado
            } else {
                size += 1; // byte normal
            }
        }
        return size;
    }
    
    /**
     * Serializa el marco a bytes para transmisión
     */
    public byte[] toBytes() {
        byte[] frame = new byte[frameSize];
        int index = 0;
        
        // Flag de inicio
        frame[index++] = FLAG;
        
        // Tipo de marco
        frame[index++] = (byte) frameType;
        
        // Número de secuencia (4 bytes)
        frame[index++] = (byte) (sequenceNumber >> 24);
        frame[index++] = (byte) (sequenceNumber >> 16);
        frame[index++] = (byte) (sequenceNumber >> 8);
        frame[index++] = (byte) sequenceNumber;
        
        // Checksum (2 bytes)
        frame[index++] = (byte) (checksum >> 8);
        frame[index++] = (byte) checksum;
        
        // Datos (con escape de caracteres especiales)
        for (byte b : data) {
            if (b == FLAG || b == ESCAPE) {
                frame[index++] = ESCAPE;
                frame[index++] = (byte) (b ^ 0x20); // XOR con 0x20
            } else {
                frame[index++] = b;
            }
        }
        
        // Flag de fin
        frame[index++] = FLAG;
        
        return frame;
    }
    
    /**
     * Deserializa bytes a marco
     */
    public static Frame fromBytes(byte[] frameBytes) {
        if (frameBytes.length < 8) { // Mínimo: flag + type + seq + checksum + flag
            return null;
        }
        
        // Verificar flags de inicio y fin
        if (frameBytes[0] != FLAG || frameBytes[frameBytes.length - 1] != FLAG) {
            return null;
        }
        
        int index = 1; // Saltar flag inicial
        
        // Leer tipo de marco
        int frameType = frameBytes[index++] & 0xFF;
        
        // Leer número de secuencia (4 bytes)
        int sequenceNumber = ((frameBytes[index++] & 0xFF) << 24) |
                           ((frameBytes[index++] & 0xFF) << 16) |
                           ((frameBytes[index++] & 0xFF) << 8) |
                           (frameBytes[index++] & 0xFF);
        
        // Leer checksum (2 bytes)
        int checksum = ((frameBytes[index++] & 0xFF) << 8) |
                      (frameBytes[index++] & 0xFF);
        
        // Leer datos (hasta el flag final)
        java.util.List<Byte> dataList = new java.util.ArrayList<>();
        while (index < frameBytes.length - 1) { // -1 para el flag final
            byte b = frameBytes[index++];
            if (b == ESCAPE) {
                if (index < frameBytes.length - 1) { // Asegurar que hay espacio para el siguiente byte
                    dataList.add((byte) (frameBytes[index++] ^ 0x20));
                }
            } else if (b != FLAG) { // No agregar el flag final a los datos
                dataList.add(b);
            }
        }
        
        // Convertir lista a array
        byte[] data = new byte[dataList.size()];
        for (int i = 0; i < data.length; i++) {
            data[i] = dataList.get(i);
        }
        
        Frame frame = new Frame(frameType, sequenceNumber, data);
        frame.checksum = checksum;
        return frame;
    }
    
    // Getters
    public int getFrameType() { return frameType; }
    public int getSequenceNumber() { return sequenceNumber; }
    public byte[] getData() { return data.clone(); }
    public int getChecksum() { return checksum; }
    public int getFrameSize() { return frameSize; }
    
    @Override
    public String toString() {
        return String.format("Frame{type=%d, seq=%d, dataLen=%d, checksum=0x%04X}", 
                           frameType, sequenceNumber, data.length, checksum);
    }
}

