package dev.hopline.p2p

import dev.hopline.host.HoplineHost
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Path
import java.util.concurrent.TimeUnit

class PrewarmHostTest {

    @AfterEach
    fun cleanup() {
        HoplineHost.stop()
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    fun `prewarmed P2pHost accepts guest before bindLanPort and serves TCP once bound`(@TempDir tempDir: Path) {
        val backend = FolderSignalStore(tempDir.resolve("cloud"))
        val roomId = "prewarm-room"
        val host = P2pHost(
            store = backend,
            roomId = roomId,
            lanPort = 0,
            keyFile = tempDir.resolve("p2p-key"),
            stunServers = emptyList(),
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )
        val offer = host.start()
        assertNotNull(offer)

        val client = P2pClient(
            store = backend,
            roomId = roomId,
            offer = offer!!,
            stunServers = emptyList(),
            peerName = "Guest",
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )

        val echoServer = ServerSocket(0, 50, InetAddress.getLoopbackAddress())
        val echoThread = Thread({
            while (!echoServer.isClosed) {
                val s = try {
                    echoServer.accept()
                } catch (_: Exception) {
                    break
                }
                Thread({
                    s.use { sock ->
                        val buf = ByteArray(1024)
                        val n = sock.getInputStream().read(buf)
                        if (n > 0) {
                            sock.getOutputStream().write(buf, 0, n)
                            sock.getOutputStream().flush()
                        }
                    }
                }, "Prewarm-Echo").apply { isDaemon = true }.start()
            }
        }, "Prewarm-Accept").apply { isDaemon = true; start() }

        try {
            val localPort = client.connect(timeoutMs = 10_000L)
            assertNotNull(localPort)

            // Bind LAN port after the guest already connected to the prewarmed host.
            host.bindLanPort(echoServer.localPort)

            Socket(InetAddress.getLoopbackAddress(), localPort!!).use { sock ->
                sock.soTimeout = 5_000
                val payload = "hello-prewarm".toByteArray()
                sock.getOutputStream().write(payload)
                sock.getOutputStream().flush()
                val reply = ByteArray(payload.size)
                var read = 0
                while (read < reply.size) {
                    val n = sock.getInputStream().read(reply, read, reply.size - read)
                    if (n < 0) break
                    read += n
                }
                assertEquals("hello-prewarm", String(reply, 0, read))
            }
        } finally {
            client.close()
            host.stop()
            echoServer.close()
            echoThread.interrupt()
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    fun `HoplineHost prewarm reuses session and inviteCode when adopted`(@TempDir tempDir: Path) {
        val worldDir = tempDir.resolve("world")
        val keyDir = tempDir.resolve("keys")
        java.nio.file.Files.createDirectories(worldDir)
        java.nio.file.Files.createDirectories(keyDir)

        val code = HoplineHost.prewarm(
            worldName = "StageWorld",
            worldDir = worldDir,
            port = 0,
            keyDir = keyDir,
            ttlMs = 30_000L,
        ).get(15, TimeUnit.SECONDS)

        assertNotNull(code)
        assertTrue(code!!.startsWith("hop1:"))
        val prewarmedSession = HoplineHost.current()
        assertNotNull(prewarmedSession)
        assertTrue(prewarmedSession!!.prewarmed)
        assertTrue(prewarmedSession.offerHandedOut)
        val p2pHost = prewarmedSession.p2pHost
        assertNotNull(p2pHost)

        val fakeServer = Any()
        val fakePort = ServerSocket(0).use { it.localPort }
        val adopted = HoplineHost.start(fakeServer, "StageWorld", worldDir, fakePort, keyDir)
        assertSame(prewarmedSession, adopted)
        assertFalse(adopted.prewarmed)
        assertSame(fakeServer, adopted.server)
        assertEquals(fakePort, adopted.port)
        assertSame(p2pHost, adopted.p2pHost)
        assertTrue(adopted.inviteCode()!!.startsWith("hop1:"))

        HoplineHost.stopPrewarmed()
        assertNotNull(HoplineHost.current())
        HoplineHost.stop()
        assertNull(HoplineHost.current())
    }
}
