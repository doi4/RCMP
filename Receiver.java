import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.io.FileOutputStream;

public class Receiver {

    static final int PACKET_SIZE = 1450;

    private int port;
    private String filename;

    public Receiver(int port, String filename) {
        this.port = port;
        this.filename = filename;
    }

    public void receive() throws Exception {

        try (DatagramSocket socket = new DatagramSocket(port);
             FileOutputStream fileOut = new FileOutputStream(filename)) {

            System.out.println("Waiting for packets on port " + port + "...");

            byte[] ackBytes = "ACK".getBytes();

            byte[] buffer = new byte[PACKET_SIZE];
            int packetCount = 0;

            while (true) {
                DatagramPacket dataPacket = new DatagramPacket(buffer, buffer.length);
                socket.receive(dataPacket);  // blocks until a packet arrives

                int bytesReceived = dataPacket.getLength();
                packetCount++;
                System.out.println("Received packet #" + packetCount + " (" + bytesReceived + " bytes)");

                fileOut.write(dataPacket.getData(), 0, bytesReceived);

                InetAddress senderAddress = dataPacket.getAddress();
                int senderPort            = dataPacket.getPort();

                DatagramPacket ackPacket = new DatagramPacket(ackBytes, ackBytes.length, senderAddress, senderPort);
                socket.send(ackPacket);
                System.out.println("Sent ACK to " + senderAddress + ":" + senderPort);

                if (bytesReceived < PACKET_SIZE) {
                    System.out.println("Last packet received. Transfer complete!");
                    break;
                }
            }

            System.out.println("Done! Received " + packetCount + " packets total.");
            System.out.println("File saved to: " + filename);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.out.println("Usage: java Receiver <port> <output filename>");
            return;
        }

        int    port     = Integer.parseInt(args[0]);
        String filename = args[1];

        Receiver receiver = new Receiver(port, filename);
        receiver.receive();
    }
}