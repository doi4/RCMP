import java.io.File;
import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.io.FileInputStream;
import java.util.Random;
import java.nio.ByteBuffer;

public class Sender {

    static final int PKT_SIZE    = 1450;
    static final int HEADER_SIZE = 12;  
    static final int TOTAL_SIZE  = HEADER_SIZE + PKT_SIZE;
    static final int ACK_SIZE    = 8;   

    private String destAddress;
    private int    port;
    private String filename;

    public Sender(String destAddress, int port, String filename) {
        this.destAddress = destAddress;
        this.port        = port;
        this.filename    = filename;
    }

    public void send() throws Exception {
        InetAddress address      = InetAddress.getByName(destAddress);
        int         connectionId = new Random().nextInt(); // unique ID so Receiver can ignore other Senders
        File        file         = new File(filename);
        int         fileSize     = (int) file.length();

        System.out.println("Connection ID: " + connectionId);
        System.out.println("File size: " + fileSize + " bytes");

        try (FileInputStream fileIn = new FileInputStream(file);
             DatagramSocket socket  = new DatagramSocket()) {

            byte[]     pktBuf     = new byte[TOTAL_SIZE];
            ByteBuffer pktByteBuf = ByteBuffer.wrap(pktBuf); // wraps the array so we can write ints into it
            byte[]     ackBuf     = new byte[ACK_SIZE];
            ByteBuffer ackByteBuf = ByteBuffer.wrap(ackBuf);
            byte[]     dataBuf    = new byte[PKT_SIZE];

            int bytesRead;
            int packetNum = 0;

            while ((bytesRead = fileIn.read(dataBuf)) != -1) {
                // clear() resets ByteBuffer's position to 0 so we overwrite from the start each iteration
                pktByteBuf.clear();
                pktByteBuf.putInt(connectionId);
                pktByteBuf.putInt(fileSize);
                pktByteBuf.putInt(packetNum);

                // copy file data into the packet buffer right after the header
                System.arraycopy(dataBuf, 0, pktBuf, HEADER_SIZE, bytesRead);

                // only send header + actual bytes read, not the full buffer
                int totalBytes = HEADER_SIZE + bytesRead;
                DatagramPacket dataPacket = new DatagramPacket(pktBuf, totalBytes, address, port);
                socket.send(dataPacket);
                System.out.println("Sent packet #" + packetNum + " (" + bytesRead + " data bytes)");

                // stop-and-go: wait for ACK before sending next packet
                DatagramPacket ackPacket = new DatagramPacket(ackBuf, ackBuf.length);
                socket.receive(ackPacket); // blocks until ACK arrives

                ackByteBuf.clear();
                int ackedConnectionId = ackByteBuf.getInt();
                int ackedPacketNum    = ackByteBuf.getInt();
                System.out.println("ACK received — connectionId: " + ackedConnectionId
                        + ", last good packet: #" + ackedPacketNum);

                packetNum++;
            }

            System.out.println("Done! Sent " + packetNum + " packets total.");
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.out.println("Usage: java Sender <host> <port> <filename>");
            return;
        }

        String host     = args[0];
        int    port     = Integer.parseInt(args[1]);
        String filename = args[2];

        Sender sender = new Sender(host, port, filename);
        sender.send();
    }
}
