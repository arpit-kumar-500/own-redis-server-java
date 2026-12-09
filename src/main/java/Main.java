import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.math.BigInteger;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Main {

    private static final Map<String, ValueEntry> database =
        new ConcurrentHashMap<>();

    private static final Map<String, ListState> lists =
        new ConcurrentHashMap<>();

    private static final Map<String, StreamState> streams =
        new ConcurrentHashMap<>();

    private static class ValueEntry {
        private final String value;
        private final long expiresAtMillis;

        private ValueEntry(String value, long expiresAtMillis) {
            this.value = value;
            this.expiresAtMillis = expiresAtMillis;
        }
    }

    private static class ListState {
        private final List<String> values = new ArrayList<>();
        private final Deque<Object> waiters = new ArrayDeque<>();
    }

    private static class StreamState {
        private final List<StreamEntry> entries = new ArrayList<>();
    }

    private static class StreamEntry {
        private final String id;
        private final List<String> fields;

        private StreamEntry(String id, List<String> fields) {
            this.id = id;
            this.fields = fields;
        }
    }

    private static class StreamId implements Comparable<StreamId> {
        private final BigInteger millisecondsTime;
        private final BigInteger sequenceNumber;

        private StreamId(BigInteger millisecondsTime, BigInteger sequenceNumber) {
            this.millisecondsTime = millisecondsTime;
            this.sequenceNumber = sequenceNumber;
        }

        @Override
        public int compareTo(StreamId other) {
            int timeComparison =
                millisecondsTime.compareTo(other.millisecondsTime);

            if (timeComparison != 0) {
                return timeComparison;
            }

            return sequenceNumber.compareTo(other.sequenceNumber);
        }
    }

    public static void main(String[] args) {
        int port = 6379;

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            serverSocket.setReuseAddress(true);

            while (true) {
                Socket clientSocket = serverSocket.accept();
                Thread clientThread =
                    new Thread(() -> handleClient(clientSocket));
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
                    writeResponse(output, "+PONG\r\n");

                } else if (commandName.equalsIgnoreCase("ECHO")
                        && command.size() == 2) {
                    writeBulkString(output, command.get(1));

                } else if (commandName.equalsIgnoreCase("RPUSH")
                        && command.size() >= 3) {
                    String key = command.get(1);
                    ListState list = lists.computeIfAbsent(
                        key, ignored -> new ListState());

                    int length;
                    synchronized (list) {
                        for (int i = 2; i < command.size(); i++) {
                            list.values.add(command.get(i));
                        }
                        length = list.values.size();
                        list.notifyAll();
                    }

                    writeResponse(output, ":" + length + "\r\n");

                } else if (commandName.equalsIgnoreCase("LPUSH")
                        && command.size() >= 3) {
                    String key = command.get(1);
                    ListState list = lists.computeIfAbsent(
                        key, ignored -> new ListState());

                    int length;
                    synchronized (list) {
                        for (int i = 2; i < command.size(); i++) {
                            list.values.add(0, command.get(i));
                        }
                        length = list.values.size();
                        list.notifyAll();
                    }

                    writeResponse(output, ":" + length + "\r\n");

                } else if (commandName.equalsIgnoreCase("LLEN")
                        && command.size() == 2) {
                    ListState list = lists.get(command.get(1));
                    int length = 0;

                    if (list != null) {
                        synchronized (list) {
                            length = list.values.size();
                        }
                    }

                    writeResponse(output, ":" + length + "\r\n");

                } else if (commandName.equalsIgnoreCase("BLPOP")
                        && command.size() == 3) {
                    String key = command.get(1);
                    double timeoutSeconds =
                        Double.parseDouble(command.get(2));

                    if (timeoutSeconds < 0) {
                        writeResponse(output,
                            "-ERR timeout is negative\r\n");
                        output.flush();
                        continue;
                    }

                    boolean waitForever = timeoutSeconds == 0;
                    long timeoutNanos =
                        (long) (timeoutSeconds * 1_000_000_000L);
                    long deadline = System.nanoTime() + timeoutNanos;

                    ListState list = lists.computeIfAbsent(
                        key, ignored -> new ListState());
                    Object waiter = new Object();
                    String value = null;
                    boolean popped = false;
                    boolean timedOut = false;

                    synchronized (list) {
                        list.waiters.addLast(waiter);

                        while (true) {
                            if (list.waiters.peekFirst() == waiter
                                    && !list.values.isEmpty()) {
                                list.waiters.removeFirst();
                                value = list.values.remove(0);
                                popped = true;
                                list.notifyAll();
                                break;
                            }

                            if (!waitForever) {
                                long remainingNanos =
                                    deadline - System.nanoTime();

                                if (remainingNanos <= 0) {
                                    list.waiters.remove(waiter);
                                    list.notifyAll();
                                    timedOut = true;
                                    break;
                                }

                                long remainingMillis =
                                    remainingNanos / 1_000_000;
                                int extraNanos =
                                    (int) (remainingNanos % 1_000_000);

                                try {
                                    list.wait(
                                        remainingMillis, extraNanos);
                                } catch (InterruptedException e) {
                                    list.waiters.remove(waiter);
                                    list.notifyAll();
                                    Thread.currentThread().interrupt();
                                    timedOut = true;
                                    break;
                                }
                            } else {
                                try {
                                    list.wait();
                                } catch (InterruptedException e) {
                                    list.waiters.remove(waiter);
                                    list.notifyAll();
                                    Thread.currentThread().interrupt();
                                    timedOut = true;
                                    break;
                                }
                            }
                        }
                    }

                    if (popped) {
                        writeArrayOfBulkStrings(
                            output, List.of(key, value));
                    } else if (timedOut) {
                        writeResponse(output, "*-1\r\n");
                    }

                } else if (commandName.equalsIgnoreCase("LPOP")
                        && (command.size() == 2 || command.size() == 3)) {
                    String key = command.get(1);
                    ListState list = lists.get(key);

                    if (command.size() == 2) {
                        String value = null;

                        if (list != null) {
                            synchronized (list) {
                                if (!list.values.isEmpty()) {
                                    value = list.values.remove(0);
                                    list.notifyAll();
                                }
                            }
                        }

                        if (value == null) {
                            writeResponse(output, "$-1\r\n");
                        } else {
                            writeBulkString(output, value);
                        }
                    } else {
                        int count = Integer.parseInt(command.get(2));
                        List<String> removed = new ArrayList<>();

                        if (list != null) {
                            synchronized (list) {
                                int elementsToRemove =
                                    Math.min(
                                        Math.max(count, 0),
                                        list.values.size());

                                for (int i = 0; i < elementsToRemove; i++) {
                                    removed.add(list.values.remove(0));
                                }
                                list.notifyAll();
                            }
                        }

                        writeArrayOfBulkStrings(output, removed);
                    }

                } else if (commandName.equalsIgnoreCase("LRANGE")
                        && command.size() == 4) {
                    String key = command.get(1);
                    int start = Integer.parseInt(command.get(2));
                    int stop = Integer.parseInt(command.get(3));
                    ListState list = lists.get(key);
                    List<String> result = new ArrayList<>();

                    if (list != null) {
                        synchronized (list) {
                            int length = list.values.size();

                            int normalizedStart = start < 0
                                ? Math.max(length + start, 0)
                                : start;

                            int normalizedStop = stop < 0
                                ? Math.max(length + stop, 0)
                                : stop;

                            if (normalizedStart <= normalizedStop
                                    && normalizedStart < length) {
                                int end = Math.min(
                                    normalizedStop, length - 1);

                                for (int i = normalizedStart; i <= end; i++) {
                                    result.add(list.values.get(i));
                                }
                            }
                        }
                    }

                    writeArrayOfBulkStrings(output, result);

                } else if (commandName.equalsIgnoreCase("XADD")
                        && command.size() >= 5
                        && (command.size() - 3) % 2 == 0) {
                    String key = command.get(1);
                    String id = command.get(2);
                    StreamId parsedId;

                    try {
                        parsedId = parseStreamId(id);
                    } catch (IllegalArgumentException e) {
                        writeResponse(output,
                            "-ERR Invalid stream ID specified as stream command argument\r\n");
                        output.flush();
                        continue;
                    }

                    if (parsedId.millisecondsTime.signum() == 0
                            && parsedId.sequenceNumber.signum() == 0) {
                        writeResponse(output,
                            "-ERR The ID specified in XADD must be greater than 0-0\r\n");
                        output.flush();
                        continue;
                    }

                    List<String> fields = new ArrayList<>();
                    for (int i = 3; i < command.size(); i++) {
                        fields.add(command.get(i));
                    }

                    StreamState stream = streams.computeIfAbsent(
                        key, ignored -> new StreamState());
                    boolean invalidId = false;

                    synchronized (stream) {
                        if (!stream.entries.isEmpty()) {
                            StreamEntry lastEntry =
                                stream.entries.get(stream.entries.size() - 1);
                            StreamId lastId = parseStreamId(lastEntry.id);

                            if (parsedId.compareTo(lastId) <= 0) {
                                invalidId = true;
                            }
                        }

                        if (!invalidId) {
                            stream.entries.add(
                                new StreamEntry(id, fields));
                        }
                    }

                    if (invalidId) {
                        writeResponse(output,
                            "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n");
                    } else {
                        writeBulkString(output, id);
                    }

                } else if (commandName.equalsIgnoreCase("SET")
                        && (command.size() == 3 || command.size() == 5)) {
                    String key = command.get(1);
                    String value = command.get(2);
                    long expiresAtMillis = Long.MAX_VALUE;

                    if (command.size() == 5
                            && command.get(3).equalsIgnoreCase("PX")) {
                        long expiryMillis = Long.parseLong(command.get(4));
                        expiresAtMillis =
                            System.currentTimeMillis() + expiryMillis;
                    } else if (command.size() == 5) {
                        writeResponse(output,
                            "-ERR unsupported SET option\r\n");
                        output.flush();
                        continue;
                    }

                    database.put(
                        key, new ValueEntry(value, expiresAtMillis));
                    writeResponse(output, "+OK\r\n");

                } else if (commandName.equalsIgnoreCase("GET")
                        && command.size() == 2) {
                    String key = command.get(1);
                    ValueEntry entry = database.get(key);

                    if (entry == null
                            || entry.expiresAtMillis
                                <= System.currentTimeMillis()) {
                        if (entry != null) {
                            database.remove(key, entry);
                        }
                        writeResponse(output, "$-1\r\n");
                    } else {
                        writeBulkString(output, entry.value);
                    }

                } else if (commandName.equalsIgnoreCase("TYPE")
                        && command.size() == 2) {
                    String key = command.get(1);
                    ValueEntry entry = database.get(key);

                    if (entry != null
                            && entry.expiresAtMillis
                                > System.currentTimeMillis()) {
                        writeResponse(output, "+string\r\n");
                    } else {
                        if (entry != null) {
                            database.remove(key, entry);
                        }

                        if (streams.containsKey(key)) {
                            writeResponse(output, "+stream\r\n");
                        } else if (lists.containsKey(key)) {
                            writeResponse(output, "+list\r\n");
                        } else {
                            writeResponse(output, "+none\r\n");
                        }
                    }

                } else {
                    writeResponse(output,
                        "-ERR unknown or invalid command\r\n");
                }

                output.flush();
            }

        } catch (IOException e) {
            System.out.println("Client error: " + e.getMessage());
        }
    }

    private static StreamId parseStreamId(String id) {
        String[] parts = id.split("-", -1);

        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid stream ID");
        }

        BigInteger millisecondsTime = new BigInteger(parts[0]);
        BigInteger sequenceNumber = new BigInteger(parts[1]);

        if (millisecondsTime.signum() < 0 || sequenceNumber.signum() < 0) {
            throw new IllegalArgumentException("Invalid stream ID");
        }

        return new StreamId(millisecondsTime, sequenceNumber);
    }

    private static void writeResponse(
            OutputStream output, String response) throws IOException {
        output.write(response.getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBulkString(
            OutputStream output, String value) throws IOException {
        byte[] data = value.getBytes(StandardCharsets.UTF_8);
        String header = "$" + data.length + "\r\n";

        output.write(header.getBytes(StandardCharsets.UTF_8));
        output.write(data);
        output.write("\r\n".getBytes(StandardCharsets.UTF_8));
    }

    private static void writeArrayOfBulkStrings(
            OutputStream output, List<String> values) throws IOException {
        writeResponse(output, "*" + values.size() + "\r\n");

        for (String value : values) {
            writeBulkString(output, value);
        }
    }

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

            elements.add(new String(content, StandardCharsets.UTF_8));
        }

        return elements;
    }
}