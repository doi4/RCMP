import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.io.FileInputStream;

public class Sender {

    static final int PACKET_SIZE = 1450;

    private String destAddress;
    private int port;
    private String filename;

    public Sender(String destAddress, int port, String filename) {
        this.destAddress = destAddress;
        this.port = port;
        this.filename = filename;
    }

    public void send() throws Exception {
        InetAddress address = InetAddress.getByName(destAddress);

        try (FileInputStream fileIn = new FileInputStream(filename);
             DatagramSocket socket = new DatagramSocket()) {

            byte[] ackBuffer = new byte[3];

            byte[] buffer = new byte[PACKET_SIZE];
            int bytesRead;
            int packetCount = 0;

            while ((bytesRead = fileIn.read(buffer)) != -1) {

                DatagramPacket dataPacket = new DatagramPacket(buffer, bytesRead, address, port);
                socket.send(dataPacket);
                packetCount++;
                System.out.println("Sent packet #" + packetCount + " (" + bytesRead + " bytes)");

                DatagramPacket ackPacket = new DatagramPacket(ackBuffer, ackBuffer.length);
                socket.receive(ackPacket);  // blocks here until ACK arrives

                String ackMessage = new String(ackPacket.getData(), 0, ackPacket.getLength());
                System.out.println("Received: " + ackMessage);
            }

            System.out.println("Done! Sent " + packetCount + " packets total.");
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