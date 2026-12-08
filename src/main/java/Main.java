
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class Main {

  public static void main(String[] args) {
    System.out.println("Logs from your program will appear here!");

    int port = 6379;

    try (ServerSocket serverSocket = new ServerSocket(port)) {

      serverSocket.setReuseAddress(true);

      // Continuously accept incoming clients
      while (true) {
        Socket clientSocket = serverSocket.accept();

        // Create a separate thread for each client
        Thread clientThread = new Thread(() -> {
          handleClient(clientSocket);
        });

        clientThread.start();
      }

    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  // Handle communication with an individual client
  private static void handleClient(Socket clientSocket) {

    try (Socket socket = clientSocket) {

      InputStream inputStream = socket.getInputStream();
      byte[] buffer = new byte[1024];
      int bytesRead;

      // Keep responding until the client disconnects
      while ((bytesRead = inputStream.read(buffer)) != -1) {

        socket.getOutputStream().write(
            "+PONG\r\n".getBytes(StandardCharsets.UTF_8)
        );

      }

    } catch (IOException e) {
      System.out.println("Client connection error: " + e.getMessage());
    }
  }
}
