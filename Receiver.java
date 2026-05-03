import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.io.FileOutputStream;
import java.nio.ByteBuffer;

public class Receiver {

    static final int PKT_SIZE    = 1450;
    static final int HEADER_SIZE = 13;  // connectionId(4) + fileSize(4) + packetNum(4) + needsAck(1)
    static final int TOTAL_SIZE  = HEADER_SIZE + PKT_SIZE;
    static final int ACK_SIZE    = 8;

    private int    port;
    private String filename;

    public Receiver(int port, String filename) {
        this.port     = port;
        this.filename = filename;
    }

    public void receive() throws Exception {

        try (DatagramSocket socket    = new DatagramSocket(port);
             FileOutputStream fileOut = new FileOutputStream(filename)) {

            System.out.println("Waiting for packets on port " + port + "...");

            byte[]     pktBuf     = new byte[TOTAL_SIZE];
            ByteBuffer pktByteBuf = ByteBuffer.wrap(pktBuf); // wraps the array so we can read ints from it
            byte[]     ackBuf     = new byte[ACK_SIZE];
            ByteBuffer ackByteBuf = ByteBuffer.wrap(ackBuf);

            int connectionId   = -1; // locked in from the first packet we accept
            int fileSize       = -1;
            int bytesReceived  = 0;
            int lastGoodPacket = -1; // -1 so the first expected packet number is 0
            int packetCount    = 0;

            while (true) {
                DatagramPacket incomingPacket = new DatagramPacket(pktBuf, pktBuf.length);
                socket.receive(incomingPacket); // blocks until a packet arrives

                // parse header fields out of the front of the packet
                pktByteBuf.clear();
                int incomingConnectionId = pktByteBuf.getInt();
                int incomingFileSize     = pktByteBuf.getInt();
                int incomingPacketNum    = pktByteBuf.getInt();
                int needsAck             = pktByteBuf.get() & 0xFF; // & 0xFF converts signed byte to unsigned int

                // subtract header to find how many bytes of file data are in this packet
                int dataBytesInPacket = incomingPacket.getLength() - HEADER_SIZE;

                System.out.println("--- Incoming packet ---");
                System.out.println("  Connection ID : " + incomingConnectionId);
                System.out.println("  File size     : " + incomingFileSize + " bytes");
                System.out.println("  Packet #      : " + incomingPacketNum);
                System.out.println("  Data bytes    : " + dataBytesInPacket);
                System.out.println("  Needs ACK     : " + (needsAck == 1 ? "yes" : "no"));

                // lock in connectionId and fileSize from the very first valid packet
                if (connectionId == -1) {
                    connectionId = incomingConnectionId;
                    fileSize     = incomingFileSize;
                    System.out.println("Locked in connection ID: " + connectionId + ", expecting " + fileSize + " bytes total.");
                }

                // ignore packets from any other sender
                if (incomingConnectionId != connectionId) {
                    System.out.println("  *** IGNORED — wrong connection ID ("
                            + incomingConnectionId + " != " + connectionId + ") ***");
                    continue; // skip ACK and data write, go back to waiting
                }

                int expectedPacketNum = lastGoodPacket + 1;

                if (incomingPacketNum == expectedPacketNum) {
                    // in-order packet: write data to file, skip past the header bytes
                    fileOut.write(pktBuf, HEADER_SIZE, dataBytesInPacket);
                    bytesReceived  += dataBytesInPacket;
                    lastGoodPacket  = incomingPacketNum;
                    packetCount++;
                    System.out.println("  Written to file. Total bytes received: "
                            + bytesReceived + " / " + fileSize);
                } else if (incomingPacketNum <= lastGoodPacket) {
                    // old/repeat packet: Sender is retransmitting, don't write but still ACK
                    System.out.println("  *** OLD packet (already have up to #" + lastGoodPacket + "). Skipping write. ***");
                } else {
                    // out-of-order: drop the packet, ACK will tell Sender the last good one
                    System.out.println("  *** OUT OF ORDER — expected #" + expectedPacketNum
                            + " but got #" + incomingPacketNum + ". Dropping. ***");
                    continue; // don't ACK future packets — Sender will timeout and resend
                }

                // reply to wherever this packet came from, only if requested
                if (needsAck == 1) {
                    InetAddress senderAddress = incomingPacket.getAddress();
                    int         senderPort    = incomingPacket.getPort();

                    ackByteBuf.clear();
                    ackByteBuf.putInt(connectionId);
                    ackByteBuf.putInt(lastGoodPacket); // tell Sender the last packet successfully written

                    DatagramPacket ackPacket = new DatagramPacket(ackBuf, ACK_SIZE, senderAddress, senderPort);
                    socket.send(ackPacket);
                    System.out.println("  Sent ACK for packet #" + lastGoodPacket);
                } else {
                    System.out.println("  No ACK needed.");
                }

                // exit once we've received every byte of the file
                if (bytesReceived >= fileSize) {
                    System.out.println("\nAll " + fileSize + " bytes received. Transfer complete!");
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