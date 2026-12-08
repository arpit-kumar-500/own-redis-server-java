
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class Main {

    public static void main(String[] args) {
        int port = 6379;

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            serverSocket.setReuseAddress(true);

            while (true) {
                Socket clientSocket = serverSocket.accept();

                Thread clientThread = new Thread(() -> {
                    handleClient(clientSocket);
                });

                clientThread.start();
            }

        } catch (IOException e) {
            System.out.println("Server error: " + e.getMessage());
        }
    }

    private static void handleClient(Socket clientSocket) {
        try (Socket socket = clientSocket) {

            InputStream input = socket.getInputStream();
            OutputStream output = socket.getOutputStream();

            // Keep processing commands until disconnection
            while (true) {

                List<String> command = readRespArray(input);

                if (command == null) {
                    break;
                }

                if (command.isEmpty()) {
                    continue;
                }

                String commandName = command.get(0);

                if (commandName.equalsIgnoreCase("PING")) {
                    output.write(
                        "+PONG\r\n".getBytes(StandardCharsets.UTF_8)
                    );

                } else if (commandName.equalsIgnoreCase("ECHO")
                        && command.size() == 2) {

                    String message = command.get(1);
                    byte[] messageBytes =
                        message.getBytes(StandardCharsets.UTF_8);

                    String header = "$" + messageBytes.length + "\r\n";

                    output.write(header.getBytes(StandardCharsets.UTF_8));
                    output.write(messageBytes);
                    output.write("\r\n".getBytes(StandardCharsets.UTF_8));

                } else {
                    output.write(
                        "-ERR unknown or invalid command\r\n"
                            .getBytes(StandardCharsets.UTF_8)
                    );
                }

                output.flush();
            }

        } catch (IOException e) {
            System.out.println("Client error: " + e.getMessage());
        }
    }

    // Reads a RESP line ending in CRLF
    private static byte[] readLine(InputStream input) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        while (true) {
            int current = input.read();

            if (current == -1) {
                if (buffer.size() == 0) {
                    return null;
                }
                throw new EOFException("Incomplete RESP line");
            }

            if (current == '\r') {
                int next = input.read();

                if (next == '\n') {
                    return buffer.toByteArray();
                }

                if (next == -1) {
                    throw new EOFException("Incomplete RESP line");
                }

                buffer.write(current);
                buffer.write(next);

            } else {
                buffer.write(current);
            }
        }
    }

    // Reads exactly the requested number of bytes
    private static byte[] readExact(
            InputStream input, int length) throws IOException {

        byte[] data = new byte[length];
        int offset = 0;

        while (offset < length) {
            int count = input.read(data, offset, length - offset);

            if (count == -1) {
                throw new EOFException("Incomplete RESP bulk string");
            }

            offset += count;
        }

        return data;
    }

    // Reads a RESP array containing bulk strings
    private static List<String> readRespArray(
            InputStream input) throws IOException {

        byte[] firstLine = readLine(input);

        if (firstLine == null) {
            return null;
        }

        String arrayHeader =
            new String(firstLine, StandardCharsets.US_ASCII);

        if (!arrayHeader.startsWith("*")) {
            throw new IOException("Expected RESP array");
        }

        int count = Integer.parseInt(arrayHeader.substring(1));

        List<String> elements = new ArrayList<>();

        for (int i = 0; i < count; i++) {

            byte[] bulkHeader = readLine(input);

            if (bulkHeader == null) {
                throw new EOFException("Missing bulk string header");
            }

            String header =
                new String(bulkHeader, StandardCharsets.US_ASCII);

            if (!header.startsWith("$")) {
                throw new IOException("Expected RESP bulk string");
            }

            int length = Integer.parseInt(header.substring(1));

            if (length < 0) {
                throw new IOException("Null bulk strings not supported");
            }

            byte[] content = readExact(input, length);

            int cr = input.read();
            int lf = input.read();

            if (cr != '\r' || lf != '\n') {
                throw new IOException("Invalid bulk string terminator");
            }

            elements.add(
                new String(content, StandardCharsets.UTF_8)
            );
        }

        return elements;
    }
}
