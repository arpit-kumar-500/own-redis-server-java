
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class Main {
  public static void main(String[] args) {
    System.out.println("Logs from your program will appear here!");

    ServerSocket serverSocket = null;
    Socket clientSocket = null;
    int port = 6379;

    try {
      serverSocket = new ServerSocket(port);
      serverSocket.setReuseAddress(true);

      // Wait for a client connection
      clientSocket = serverSocket.accept();

      // Read data from the client
      InputStream inputStream = clientSocket.getInputStream();
      byte[] buffer = new byte[1024];
      int bytesRead;

      // Keep responding until the client disconnects
      while ((bytesRead = inputStream.read(buffer)) != -1) {
        clientSocket.getOutputStream().write(
            "+PONG\r\n".getBytes(StandardCharsets.UTF_8)
        );
      }

    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());

    } finally {
      try {
        if (clientSocket != null) {
          clientSocket.close();
        }
        if (serverSocket != null) {
          serverSocket.close();
        }
      } catch (IOException e) {
        System.out.println("IOException: " + e.getMessage());
      }
    }
  }
}
