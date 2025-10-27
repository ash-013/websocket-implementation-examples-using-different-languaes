import io.ktor.http.cio.websocket.*
import io.ktor.routing.*
import io.ktor.server.application.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.websocket.*
import io.ktor.websocket.*
import kotlinx.coroutines.channels.ClosedReceiveChannelException
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicInteger

class WebSocketKotlinServer {
    
    companion object {
        // Store all active connections
        private val connections = Collections.synchronizedSet<DefaultWebSocketSession>(LinkedHashSet())
        private val connectionIdCounter = AtomicInteger(0)
        
        suspend fun broadcast(message: String) {
            connections.forEach { session ->
                try {
                    session.send(Frame.Text(message))
                } catch (e: Exception) {
                    println("Error sending message to session: ${e.message}")
                }
            }
        }
    }
    
    fun start(port: Int = 9004) {
        embeddedServer(Netty, port = port) {
            install(WebSockets) {
                pingPeriod = Duration.ofSeconds(15)
                timeout = Duration.ofSeconds(15)
                maxFrameSize = Long.MAX_VALUE
                masking = false
            }
            
            routing {
                webSocket("/websocket") {
                    val connectionId = connectionIdCounter.incrementAndGet()
                    connections.add(this)
                    
                    println("New connection opened: $connectionId")
                    send(Frame.Text("Welcome to Kotlin WebSocket Server! Your ID: $connectionId"))
                    
                    try {
                        for (frame in incoming) {
                            when (frame) {
                                is Frame.Text -> {
                                    val text = frame.readText()
                                    println("Received from $connectionId: $text")
                                    
                                    // Echo back to all clients
                                    val response = "Echo from Kotlin Server [$connectionId]: $text"
                                    broadcast(response)
                                }
                                is Frame.Binary -> {
                                    println("Received binary data from $connectionId")
                                }
                                is Frame.Close -> {
                                    println("Connection $connectionId requested close")
                                }
                                else -> {
                                    println("Unknown frame type from $connectionId")
                                }
                            }
                        }
                    } catch (e: ClosedReceiveChannelException) {
                        println("Connection $connectionId closed normally")
                    } catch (e: Throwable) {
                        println("Connection $connectionId error: ${e.localizedMessage}")
                    } finally {
                        connections.remove(this)
                        println("Connection $connectionId removed. Active connections: ${connections.size}")
                    }
                }
                
                get("/status") {
                    call.respondText("Active connections: ${connections.size}")
                }
            }
        }.start(wait = true)
    }
}

fun main() {
    println("Starting Kotlin WebSocket Server on port 9004...")
    println("Connect to: ws://localhost:9004/websocket")
    println("Status endpoint: http://localhost:9004/status")
    
    val server = WebSocketKotlinServer()
    server.start()
}

/*
Dependencies needed (build.gradle.kts):

dependencies {
    implementation("io.ktor:ktor-server-core:2.3.4")
    implementation("io.ktor:ktor-server-netty:2.3.4")
    implementation("io.ktor:ktor-server-websockets:2.3.4")
    implementation("ch.qos.logback:logback-classic:1.4.11")
}

To run:
1. Create a Kotlin project with the above dependencies
2. kotlinc WebSocketKotlinServer.kt -include-runtime -d server.jar
3. java -jar server.jar

Or with Gradle:
./gradlew run
*/