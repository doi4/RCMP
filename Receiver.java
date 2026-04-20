import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;

public class Receiver {

    static final int PACKET_SIZE = 1450;

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.out.println("Usage: java Receiver <port> <outputFile>");
            return;
        }

        int    port       = Integer.parseInt(args[0]);
        String outputFile = args[1];

        try (DatagramSocket  socket  = new DatagramSocket(port);
             FileOutputStream fileOut = new FileOutputStream(outputFile)) {

            // +1 for type prefix byte
            byte[] buffer      = new byte[PACKET_SIZE + 1];
            byte[] ack         = "ACK".getBytes(StandardCharsets.UTF_8);
            int    packetCount = 0;

            System.out.println("Listening on port " + port + "...");

            while (true) {
                DatagramPacket packet =
                        new DatagramPacket(buffer, buffer.length);

                socket.receive(packet);

                int    length   = packet.getLength();
                byte   typeFlag = packet.getData()[0];   // first byte is type

                // Build ACK to send back regardless of packet type
                DatagramPacket ackPacket = new DatagramPacket(
                        ack, ack.length,
                        packet.getAddress(), packet.getPort());

                if (typeFlag == 0x01) {                  // END marker
                    socket.send(ackPacket);
                    System.out.println("Received END signal.");
                    break;
                }

                // typeFlag == 0x00: data — skip the type byte
                fileOut.write(packet.getData(), 1, length - 1);
                packetCount++;

                System.out.println("Received packet #" + packetCount +
                                   " (" + (length - 1) + " bytes)");

                socket.send(ackPacket);
            }

            fileOut.flush();
            System.out.println("File received successfully! Total packets: "
                               + packetCount);
        }
    }
}