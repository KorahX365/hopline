package dev.hopline.p2p

import dev.hopline.HookRegistration
import dev.hopline.api.udp.HoplineUdpTunnels
import dev.hopline.api.udp.UdpDirection
import dev.hopline.api.udp.UdpPacketListener
import dev.hopline.api.udp.UdpTunnelSpec
import dev.hopline.transport.Transport
import dev.hopline.util.Loopback
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class UdpTunnelTest {

    private val registrations = ArrayList<HookRegistration>()

    @AfterEach
    fun cleanup() {
        registrations.forEach { it.close() }
        registrations.clear()
        UdpTunnelRouter.resetForTests()
    }

    @Test
    fun `fragmenter splits and reassembles 24KB frame and drops on missing chunk`() {
        val frame = ByteArray(24 * 1024) { (it * 31).toByte() }
        val chunks = UdpFragmenter.fragment(42, frame)
        assertTrue(chunks.size > 20)
        assertTrue(chunks.all { it.size <= P2pEngine.MAX_DATAGRAM_PAYLOAD })

        val reassembler = UdpFragmenter.Reassembler()
        var out: ByteArray? = null
        for (c in chunks) {
            out = reassembler.accept(c)
        }
        assertNotNull(out)
        assertArrayEquals(frame, out)

        // Drop chunk 3 -> entire frame must be discarded (never emits partial).
        val broken = UdpFragmenter.fragment(43, frame)
        var brokenOut: ByteArray? = null
        for ((idx, c) in broken.withIndex()) {
            if (idx == 3) continue
            val res = reassembler.accept(c)
            if (res != null) brokenOut = res
        }
        assertNull(brokenOut)
    }

    @Test
    fun `P2pSignal keeps backwards compatibility with legacy offers and encodes udp specs`() {
        val pub = ByteArray(Crypto.PUBLIC_KEY_SIZE) { 1 }
        val legacy = P2pSignal.encodeOffer(pub, listOf(Candidate("local4", Endpoint("127.0.0.1", 12345))))
        val decodedLegacy = P2pSignal.decodeOffer(legacy)
        assertNotNull(decodedLegacy)
        assertNull(decodedLegacy!!.udp)

        val withUdp = P2pSignal.encodeOffer(
            pub,
            listOf(Candidate("local4", Endpoint("127.0.0.1", 12345))),
            udpTunnels = listOf(UdpSpec("artnet", 6454, 2, "bi", false)),
        )
        val decodedUdp = P2pSignal.decodeOffer(withUdp)
        assertNotNull(decodedUdp)
        assertEquals(1, decodedUdp!!.udp?.size)
        assertEquals(6454, decodedUdp.udp!![0].port)
        assertEquals("bi", decodedUdp.udp!![0].dir)
    }

    @Test
    @Timeout(value = 40, unit = TimeUnit.SECONDS)
    fun `Art-Net bidirectional and Resolume fragmented UDP tunnels survive host migration`(@TempDir tempDir: Path) {
        val artnetPort = DatagramSocket(0).use { it.localPort }
        val resolumePort = DatagramSocket(0).use { it.localPort }

        registrations.add(
            HoplineUdpTunnels.register(
                UdpTunnelSpec(
                    id = "artnet-test",
                    port = artnetPort,
                    channel = 2,
                    direction = UdpDirection.BIDIRECTIONAL,
                    fragmented = false,
                    forwardHostToLocalhost = false,
                ),
            ),
        )
        registrations.add(
            HoplineUdpTunnels.register(
                UdpTunnelSpec(
                    id = "resolume-test",
                    port = resolumePort,
                    channel = 3,
                    direction = UdpDirection.GUEST_TO_HOST,
                    fragmented = true,
                    forwardHostToLocalhost = false,
                ),
            ),
        )

        val artnetReceived = AtomicReference<ByteArray?>()
        val artnetLatch = CountDownLatch(1)
        val resolumeReceived = AtomicReference<ByteArray?>()
        val resolumeLatch = CountDownLatch(1)

        registrations.add(
            HoplineUdpTunnels.setHostListener(2, UdpPacketListener { sid, data ->
                artnetReceived.set(data)
                artnetLatch.countDown()
                // Simulate ArtPollReply back to guest
                HoplineUdpTunnels.sendFromHost(2, "ArtPollReply".toByteArray(), sid)
            }),
        )
        registrations.add(
            HoplineUdpTunnels.setHostListener(3, UdpPacketListener { _, data ->
                resolumeReceived.set(data)
                resolumeLatch.countDown()
            }),
        )

        val backend = FolderSignalStore(tempDir.resolve("cloud"))
        val roomId = "stagecraft-room"
        val gamePortA = ServerSocket(0).use { it.localPort }
        val hostA = P2pHost(
            store = backend,
            roomId = roomId,
            lanPort = gamePortA,
            keyFile = tempDir.resolve("key-a"),
            stunServers = emptyList(),
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )
        val offerA = hostA.start()!!
        val clientA = P2pClient(
            store = backend,
            roomId = roomId,
            offer = offerA,
            stunServers = emptyList(),
            peerName = "LJ",
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )
        assertNotNull(clientA.connect(timeoutMs = 12_000L))

        val artnetPayload = ByteArray(530) { (it + 7).toByte() }
        val resolumePayload = ByteArray(18 * 1024) { (it * 13).toByte() }

        // Guest sends Art-Net via local 127.0.0.1:<artnetPort> and receives ArtPollReply back!
        DatagramSocket(InetSocketAddress(Loopback.V4, 0)).use { ljSocket ->
            ljSocket.soTimeout = 3_000
            ljSocket.send(DatagramPacket(artnetPayload, artnetPayload.size, InetSocketAddress(Loopback.V4, artnetPort)))
            assertTrue(artnetLatch.await(5, TimeUnit.SECONDS))
            assertArrayEquals(artnetPayload, artnetReceived.get())

            val replyBuf = ByteArray(64)
            val replyPkt = DatagramPacket(replyBuf, replyBuf.size)
            ljSocket.receive(replyPkt)
            assertEquals("ArtPollReply", String(replyPkt.data, 0, replyPkt.length))
        }

        // Guest sends 18KB Resolume frame via local 127.0.0.1:<resolumePort>
        DatagramSocket(InetSocketAddress(Loopback.V4, 0)).use { vjSocket ->
            vjSocket.send(DatagramPacket(resolumePayload, resolumePayload.size, InetSocketAddress(Loopback.V4, resolumePort)))
            assertTrue(resolumeLatch.await(5, TimeUnit.SECONDS))
            assertArrayEquals(resolumePayload, resolumeReceived.get())
        }

        // Simulate SwapCraft host migration: Host A stops, Client A closes (guest sockets stay bound!), Host B starts.
        clientA.close()
        hostA.stop()

        val migratedLatch = CountDownLatch(1)
        val migratedArtnet = AtomicReference<ByteArray?>()
        registrations.add(
            HoplineUdpTunnels.setHostListener(2, UdpPacketListener { _, data ->
                migratedArtnet.set(data)
                migratedLatch.countDown()
            }),
        )

        val gamePortB = ServerSocket(0).use { it.localPort }
        val hostB = P2pHost(
            store = backend,
            roomId = roomId,
            lanPort = gamePortB,
            keyFile = tempDir.resolve("key-b"),
            stunServers = emptyList(),
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )
        val offerB = hostB.start()!!
        val clientB = P2pClient(
            store = backend,
            roomId = roomId,
            offer = offerB,
            stunServers = emptyList(),
            peerName = "LJ",
            includeLoopback = true,
            candidateTransform = { cands -> cands.filter { it.endpoint.host == "127.0.0.1" } },
        )
        try {
            assertNotNull(clientB.connect(timeoutMs = 12_000L))
            DatagramSocket(InetSocketAddress(Loopback.V4, 0)).use { ljSocket2 ->
                ljSocket2.send(DatagramPacket(artnetPayload, artnetPayload.size, InetSocketAddress(Loopback.V4, artnetPort)))
                assertTrue(migratedLatch.await(5, TimeUnit.SECONDS))
                assertArrayEquals(artnetPayload, migratedArtnet.get())
            }
        } finally {
            clientB.close()
            hostB.stop()
        }
    }
}
