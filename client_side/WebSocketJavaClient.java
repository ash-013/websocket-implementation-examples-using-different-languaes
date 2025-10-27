import javax.websocket.*;
import java.io.IOException;
import java.net.URI;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;

@ClientEndpoint
public class WebSocketJavaClient {
    
    private Session session;
    private CountDownLatch latch = new CountDownLatch(1);
    
    @OnOpen
    public void onOpen(Session session) {
        this.session = session;
        System.out.println("Connected to server: " + session.getId());
        latch.countDown();
    }
    
    @OnMessage
    public void onMessage(String message) {
        System.out.println("Received: " + message);
    }
    
    @OnClose
    public void onClose(Session session, CloseReason closeReason) {
        System.out.println("Connection closed: " + closeReason.getReasonPhrase());
        this.session = null;
    }
    
    @OnError
    public void onError(Session session, Throwable throwable) {
        System.out.println("Error: " + throwable.getMessage());
        throwable.printStackTrace();
    }
    
    public void sendMessage(String message) {
        if (session != null && session.isOpen()) {
            try {
                session.getBasicRemote().sendText(message);
            } catch (IOException e) {
                e.printStackTrace();
            }
        } else {
            System.out.println("Not connected to server");
        }
    }
    
    public void close() {
        if (session != null && session.isOpen()) {
            try {
                session.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }
    
    public boolean waitForConnection() {
        try {
            latch.await();
            return true;
        } catch (InterruptedException e) {
            e.printStackTrace();
            return false;
        }
    }
    
    public static void main(String[] args) {
        try {
            // Create WebSocket container
            WebSocketContainer container = ContainerProvider.getWebSocketContainer();
            
            // Create client instance
            WebSocketJavaClient client = new WebSocketJavaClient();
            
            // Connect to server
            URI serverUri = URI.create("ws://localhost:9003/websocket");
            System.out.println("Connecting to: " + serverUri);
            
            container.connectToServer(client, serverUri);
            
            // Wait for connection
            if (client.waitForConnection()) {
                System.out.println("Connection established!");
                
                // Send some test messages
                client.sendMessage("Hello from Java client!");
                Thread.sleep(1000);
                
                client.sendMessage("How is the server doing?");
                Thread.sleep(1000);
                
                // Interactive mode
                Scanner scanner = new Scanner(System.in);
                System.out.println("Enter messages (type 'quit' to exit):");
                
                String input;
                while (!(input = scanner.nextLine()).equals("quit")) {
                    client.sendMessage(input);
                }
                
                client.close();
                scanner.close();
            } else {
                System.out.println("Failed to connect to server");
            }
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

/*
Dependencies needed (Maven):
<dependency>
    <groupId>org.eclipse.jetty.websocket</groupId>
    <artifactId>websocket-javax-client</artifactId>
    <version>11.0.15</version>
</dependency>

To run:
1. Make sure the Java WebSocket server is running
2. javac -cp "path/to/jetty/jars/*" WebSocketJavaClient.java
3. java -cp ".:path/to/jetty/jars/*" WebSocketJavaClient
*/