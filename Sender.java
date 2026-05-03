import java.io.File;
import java.io.RandomAccessFile;
import java.net.DatagramSocket;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.util.Random;
import java.nio.ByteBuffer;

public class Sender {

    static final int PKT_SIZE     = 1450;
    static final int HEADER_SIZE  = 13;  // connectionId(4) + fileSize(4) + packetNum(4) + needsAck(1)
    static final int TOTAL_SIZE   = HEADER_SIZE + PKT_SIZE;
    static final int ACK_SIZE     = 8;
    static final int TIMEOUT_MS   = 1000;
    static final int MAX_TIMEOUTS = 5;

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
        int         totalPackets = (int) Math.ceil((double) fileSize / PKT_SIZE);

        System.out.println("Connection ID: " + connectionId);
        System.out.println("File size: " + fileSize + " bytes");

        // RandomAccessFile lets us seek() back to resend packets after a timeout
        try (RandomAccessFile raf  = new RandomAccessFile(file, "r");
             DatagramSocket socket = new DatagramSocket()) {

            socket.setSoTimeout(TIMEOUT_MS);

            byte[]     pktBuf     = new byte[TOTAL_SIZE];
            ByteBuffer pktByteBuf = ByteBuffer.wrap(pktBuf); // wraps the array so we can write ints into it
            byte[]     ackBuf     = new byte[ACK_SIZE];
            ByteBuffer ackByteBuf = ByteBuffer.wrap(ackBuf);
            byte[]     dataBuf    = new byte[PKT_SIZE];

            int packetNum           = 0;
            int lastAckedPacket     = -1;
            int gapCounter          = 0;  // increases by 1 after each successful ACK
            int nextAckPacket       = 0;  // next packet number that needs an ACK
            int consecutiveTimeouts = 0;

            while (packetNum < totalPackets) {
                // seek to correct file position so we can re-read packets when resending
                raf.seek((long) packetNum * PKT_SIZE);
                int bytesRead = raf.read(dataBuf);
                if (bytesRead == -1) break;

                boolean isLastPacket = (packetNum == totalPackets - 1);
                boolean needsAck     = (packetNum == nextAckPacket) || isLastPacket;

                // clear() resets ByteBuffer's position to 0 so we overwrite from the start each iteration
                pktByteBuf.clear();
                pktByteBuf.putInt(connectionId);
                pktByteBuf.putInt(fileSize);
                pktByteBuf.putInt(packetNum);
                pktByteBuf.put((byte)(needsAck ? 1 : 0));

                // copy file data into the packet buffer right after the header
                System.arraycopy(dataBuf, 0, pktBuf, HEADER_SIZE, bytesRead);

                // only send header + actual bytes read, not the full buffer
                int totalBytes = HEADER_SIZE + bytesRead;
                DatagramPacket dataPacket = new DatagramPacket(pktBuf, totalBytes, address, port);
                socket.send(dataPacket);
                System.out.println("Sent packet #" + packetNum + " (" + bytesRead + " data bytes, needsAck=" + needsAck + ")");

                if (!needsAck) {
                    packetNum++;
                    continue;
                }

                // stop-and-go: wait for ACK before sending next packet
                try {
                    DatagramPacket ackPacket = new DatagramPacket(ackBuf, ackBuf.length);
                    socket.receive(ackPacket); // blocks until ACK arrives
                    consecutiveTimeouts = 0;

                    ackByteBuf.clear();
                    int ackedConnectionId = ackByteBuf.getInt();
                    int ackedPacketNum    = ackByteBuf.getInt();
                    System.out.println("ACK received — connectionId: " + ackedConnectionId
                            + ", last good packet: #" + ackedPacketNum);

                    lastAckedPacket = ackedPacketNum;

                    if (ackedPacketNum == packetNum) {
                        // receiver is caught up — increase the gap before the next ACK
                        nextAckPacket = packetNum + gapCounter + 1;
                        gapCounter++;
                        packetNum++;
                    } else {
                        // receiver missed packets, resend from after its last good one
                        System.out.println("  *** Missed packets — resending from #" + (ackedPacketNum + 1) + " ***");
                        packetNum     = ackedPacketNum + 1;
                        gapCounter    = 0;
                        nextAckPacket = packetNum; // first resent packet must be ACKed
                    }

                } catch (SocketTimeoutException e) {
                    consecutiveTimeouts++;
                    System.out.println("  *** Timeout #" + consecutiveTimeouts
                            + " — no ACK received for packet #" + packetNum + " ***");

                    if (consecutiveTimeouts >= MAX_TIMEOUTS) {
                        if (isLastPacket) {
                            System.out.println("File transfer success unknown.");
                        } else {
                            System.out.println("Receiver stopped responding. Exiting.");
                        }
                        return;
                    }

                    // resend from packet after the last one the Receiver confirmed
                    packetNum     = lastAckedPacket + 1;
                    gapCounter    = 0;
                    nextAckPacket = packetNum; // first resent packet must be ACKed
                }
            }

            System.out.println("Done! Sent " + totalPackets + " packets total.");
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