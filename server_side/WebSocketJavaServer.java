import javax.websocket.*;
import javax.websocket.server.ServerEndpoint;
import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

@ServerEndpoint("/websocket")
public class WebSocketJavaServer {
    
    // Store all active sessions
    private static Set<Session> sessions = Collections.synchronizedSet(new HashSet<>());
    
    @OnOpen
    public void onOpen(Session session) {
        sessions.add(session);
        System.out.println("New connection opened: " + session.getId());
        
        try {
            session.getBasicRemote().sendText("Welcome to Java WebSocket Server!");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
    
    @OnMessage
    public void onMessage(String message, Session session) {
        System.out.println("Received from " + session.getId() + ": " + message);
        
        // Broadcast message to all connected clients
        String response = "Echo from Java Server: " + message;
        broadcastMessage(response);
    }
    
    @OnClose
    public void onClose(Session session, CloseReason closeReason) {
        sessions.remove(session);
        System.out.println("Connection closed: " + session.getId() + 
                          " Reason: " + closeReason.getReasonPhrase());
    }
    
    @OnError
    public void onError(Session session, Throwable throwable) {
        System.out.println("Error for session " + session.getId() + ": " + throwable.getMessage());
        throwable.printStackTrace();
    }
    
    // Broadcast message to all connected clients
    private void broadcastMessage(String message) {
        synchronized (sessions) {
            for (Session session : sessions) {
                try {
                    if (session.isOpen()) {
                        session.getBasicRemote().sendText(message);
                    }
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
    }
    
    // Send message to specific session
    public static void sendMessageToSession(String sessionId, String message) {
        synchronized (sessions) {
            for (Session session : sessions) {
                if (session.getId().equals(sessionId) && session.isOpen()) {
                    try {
                        session.getBasicRemote().sendText(message);
                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                    break;
                }
            }
        }
    }
    
    public static int getActiveConnectionsCount() {
        return sessions.size();
    }
}

/*
Main server runner class - you'll need this to start the server
*/

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.websocket.jsr356.server.deploy.WebSocketServerContainerInitializer;

public class JavaWebSocketServerRunner {
    public static void main(String[] args) throws Exception {
        Server server = new Server(9003);
        
        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        server.setHandler(context);
        
        // Initialize WebSocket support
        WebSocketServerContainerInitializer.configure(context, (servletContext, wsContainer) -> {
            wsContainer.addEndpoint(WebSocketJavaServer.class);
        });
        
        System.out.println("Starting Java WebSocket Server on port 9003...");
        server.start();
        System.out.println("Server started! Connect to ws://localhost:9003/websocket");
        server.join();
    }
}

/*
Dependencies needed (Maven):
<dependency>
    <groupId>org.eclipse.jetty.websocket</groupId>
    <artifactId>websocket-javax-server</artifactId>
    <version>11.0.15</version>
</dependency>
<dependency>
    <groupId>org.eclipse.jetty</groupId>
    <artifactId>jetty-server</artifactId>
    <version>11.0.15</version>
</dependency>
<dependency>
    <groupId>org.eclipse.jetty</groupId>
    <artifactId>jetty-servlet</artifactId>
    <version>11.0.15</version>
</dependency>

To run:
1. javac -cp "path/to/jetty/jars/*" *.java
2. java -cp ".:path/to/jetty/jars/*" JavaWebSocketServerRunner
*/