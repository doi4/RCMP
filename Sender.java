import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class Sender {

    static final int PACKET_SIZE = 1450;
    static final int TIMEOUT_MS  = 500;
    static final int MAX_RETRIES = 10;

    private String destAddress;
    private int port;
    private String filename;

    public Sender(String destAddress, int port, String filename) {
        this.destAddress = destAddress;
        this.port        = port;
        this.filename    = filename;
    }

    public void send() throws Exception {
        InetAddress address = InetAddress.getByName(destAddress);

        try (FileInputStream fileIn = new FileInputStream(filename);
             DatagramSocket  socket = new DatagramSocket()) {

            socket.setSoTimeout(TIMEOUT_MS);

            byte[] ackBuffer = new byte[3];
            // +1 byte for type prefix: 0x00 = data, 0x01 = END
            byte[] buffer    = new byte[PACKET_SIZE + 1];
            buffer[0]        = 0x00;

            int bytesRead;
            int packetCount = 0;

            while ((bytesRead = fileIn.read(buffer, 1, PACKET_SIZE)) != -1) {

                DatagramPacket dataPacket =
                        new DatagramPacket(buffer, bytesRead + 1, address, port);

                sendWithRetry(socket, dataPacket, ackBuffer);
                packetCount++;

                System.out.println("Sent packet #" + packetCount +
                                   " (" + bytesRead + " bytes)");
            }

            // Send END marker (type byte 0x01 only — no "END" string in data bytes)
            byte[] endMsg   = new byte[]{ 0x01 };
            DatagramPacket endPacket =
                    new DatagramPacket(endMsg, endMsg.length, address, port);

            sendWithRetry(socket, endPacket, ackBuffer);

            System.out.println("Done! Sent " + packetCount + " packets total.");
        }
    }

    private void sendWithRetry(DatagramSocket socket,
                               DatagramPacket outPacket,
                               byte[] ackBuffer) throws Exception {
        DatagramPacket ackPacket =
                new DatagramPacket(ackBuffer, ackBuffer.length);

        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            socket.send(outPacket);
            try {
                socket.receive(ackPacket);
                String ack = new String(
                        ackPacket.getData(), 0, ackPacket.getLength(),
                        StandardCharsets.UTF_8);
                System.out.println("Received: " + ack);
                return; // ACK confirmed
            } catch (SocketTimeoutException e) {
                System.out.println("Timeout, retrying... (" + attempt + "/" + MAX_RETRIES + ")");
            }
        }
        throw new IOException("Transfer failed: no ACK after " + MAX_RETRIES + " attempts");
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