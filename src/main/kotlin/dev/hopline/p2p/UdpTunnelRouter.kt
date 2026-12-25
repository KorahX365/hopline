package dev.hopline.p2p

import dev.hopline.Hopline
import dev.hopline.api.udp.HoplineUdpTunnels
import dev.hopline.api.udp.UdpDirection
import dev.hopline.api.udp.UdpTunnelSpec
import dev.hopline.util.Loopback
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.SocketAddress
import java.net.SocketException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * Routes optional P2P UDP tunnels (e.g. Art-Net 6454, Resolume 6455) over [P2pEngine] datagram
 * channels `2..7`. Guest-side local sockets on `127.0.0.1:<port>` stay bound across world leaves
 * and SwapCraft host migrations, and are closed when this client becomes the host so StageCraft's
 * `0.0.0.0:<port>` receivers can take localhost traffic.
 */
internal object UdpTunnelRouter {
    private const val MAX_UDP_READ = 65_535

    private class ClientBinding(
        val engine: P2pEngine,
        val sessionId: Int,
        val specsByChannel: Map<Int, UdpTunnelSpec>,
    )

    private class HostBinding(
        val engine: P2pEngine,
        val specsByChannel: Map<Int, UdpTunnelSpec>,
    )

    private class GuestSocket(val spec: UdpTunnelSpec) {
        val closed = AtomicBoolean(false)
        @Volatile var socket: DatagramSocket? = null
        @Volatile var thread: Thread? = null
        @Volatile var lastSender: SocketAddress? = null
    }

    private class HostForwardSocket(val spec: UdpTunnelSpec) {
        val closed = AtomicBoolean(false)
        @Volatile var socket: DatagramSocket? = null
        @Volatile var thread: Thread? = null
        val target = InetSocketAddress(Loopback.V4, spec.port)
    }

    private class RelayPacer(private val bytesPerSec: Int) {
        private var tokens = bytesPerSec.toDouble()
        private var lastNs = System.nanoTime()

        @Synchronized
        fun allow(bytes: Int): Boolean {
            if (bytesPerSec <= 0) return true
            val nowNs = System.nanoTime()
            val elapsed = (nowNs - lastNs).coerceAtLeast(0L)
            lastNs = nowNs
            tokens = minOf(bytesPerSec.toDouble(), tokens + elapsed * bytesPerSec.toDouble() / 1e9)
            if (tokens < bytes) return false
            tokens -= bytes
            return true
        }
    }

    private val lock = Any()
    private val msgIdSeq = AtomicInteger(1)

    @Volatile
    private var activeClient: ClientBinding? = null

    @Volatile
    private var activeHost: HostBinding? = null

    private val guestSockets = ConcurrentHashMap<Int, GuestSocket>()
    private val hostSockets = ConcurrentHashMap<Int, HostForwardSocket>()
    private val reassemblers = ConcurrentHashMap<Long, UdpFragmenter.Reassembler>()
    private val relayPacers = ConcurrentHashMap<Int, RelayPacer>()

    fun onRegistryChanged() {
        val registeredChannels = HoplineUdpTunnels.all().map { it.channel }.toSet()
        for ((ch, gs) in guestSockets.entries) {
            if (ch !in registeredChannels) {
                closeGuestSocket(gs)
                guestSockets.remove(ch, gs)
            }
        }
    }

    fun attachHost(engine: P2pEngine) {
        val specs = HoplineUdpTunnels.all()
        if (specs.isEmpty()) return
        val byChannel = specs.associateBy { it.channel }
        synchronized(lock) {
            // Close guest-side 127.0.0.1 sockets so StageCraft's 0.0.0.0:<port> receives packets on Windows.
            closeAllGuestSocketsLocked()
            closeAllHostSocketsLocked()
            activeHost = HostBinding(engine, byChannel)
        }
        for (spec in specs) {
            if (spec.forwardHostToLocalhost) {
                ensureHostForwardSocket(spec)
            }
            engine.setDatagramHandler(spec.channel) { sessionId, payload ->
                handleHostIncoming(spec, sessionId, payload)
            }
        }
    }

    fun detachHost(engine: P2pEngine?) {
        if (engine == null) return
        synchronized(lock) {
            if (activeHost?.engine !== engine) return
            activeHost = null
            closeAllHostSocketsLocked()
        }
        for (ch in HoplineUdpTunnels.MIN_CHANNEL..HoplineUdpTunnels.MAX_CHANNEL) {
            engine.setDatagramHandler(ch, null)
        }
    }

    fun attachClient(engine: P2pEngine, sessionId: Int, offeredSpecs: List<UdpSpec>) {
        if (offeredSpecs.isEmpty()) return
        val localSpecs = HoplineUdpTunnels.all().associateBy { it.channel }
        if (localSpecs.isEmpty()) return
        val matched = HashMap<Int, UdpTunnelSpec>()
        for (offered in offeredSpecs) {
            val local = localSpecs[offered.ch] ?: continue
            val merged = local.copy(
                direction = UdpDirection.fromWire(offered.dir),
                fragmented = local.fragmented || offered.frag,
            )
            matched[offered.ch] = merged
        }
        if (matched.isEmpty()) return

        synchronized(lock) {
            activeClient = ClientBinding(engine, sessionId, matched)
        }
        for (spec in matched.values) {
            if (spec.bindGuestSocket && spec.direction.allowsGuestToHost()) {
                ensureGuestSocket(spec)
            }
            engine.setDatagramHandler(spec.channel) { sid, payload ->
                handleClientIncoming(spec, sid, payload)
            }
        }
    }

    fun detachClient(engine: P2pEngine?) {
        if (engine == null) return
        synchronized(lock) {
            if (activeClient?.engine !== engine) return
            activeClient = null
        }
        // Intentionally keep guestSockets open across world leaves / SwapCraft host migrations.
        for (ch in HoplineUdpTunnels.MIN_CHANNEL..HoplineUdpTunnels.MAX_CHANNEL) {
            engine.setDatagramHandler(ch, null)
        }
    }

    fun sendFromGuest(channel: Int, data: ByteArray): Boolean {
        val binding = activeClient ?: return false
        val spec = binding.specsByChannel[channel] ?: return false
        if (!spec.direction.allowsGuestToHost()) return false
        return sendThroughEngine(binding.engine, binding.sessionId, spec, data, isAll = false)
    }

    fun sendFromHost(channel: Int, data: ByteArray, sessionId: Int = -1): Boolean {
        val binding = activeHost ?: return false
        val spec = binding.specsByChannel[channel] ?: return false
        if (!spec.direction.allowsHostToGuest()) return false
        return if (sessionId == -1) {
            sendThroughEngine(binding.engine, -1, spec, data, isAll = true)
        } else {
            sendThroughEngine(binding.engine, sessionId, spec, data, isAll = false)
        }
    }

    private fun sendThroughEngine(
        engine: P2pEngine,
        sessionId: Int,
        spec: UdpTunnelSpec,
        data: ByteArray,
        isAll: Boolean,
    ): Boolean {
        if (data.isEmpty()) return false
        val onRelay = engine.stats().any {
            (isAll || it.sessionId == sessionId) && it.pathKind == "relay"
        }
        if (onRelay) {
            if (!spec.allowRelay) return false
            val pacer = relayPacers.computeIfAbsent(spec.channel) { RelayPacer(spec.maxRelayBytesPerSec) }
            if (!pacer.allow(data.size)) return false
        }

        if (!spec.fragmented) {
            if (data.size > P2pEngine.MAX_DATAGRAM_PAYLOAD) return false
            if (isAll) {
                engine.sendTunnelDatagramToAll(data, spec.channel, spec.allowRelay)
            } else {
                engine.sendTunnelDatagram(sessionId, data, spec.channel, spec.allowRelay)
            }
            return true
        }

        val chunks = UdpFragmenter.fragment(msgIdSeq.getAndIncrement(), data)
        if (chunks.isEmpty()) return false
        for (chunk in chunks) {
            if (isAll) {
                engine.sendTunnelDatagramToAll(chunk, spec.channel, spec.allowRelay)
            } else {
                engine.sendTunnelDatagram(sessionId, chunk, spec.channel, spec.allowRelay)
            }
        }
        return true
    }

    private fun handleHostIncoming(spec: UdpTunnelSpec, sessionId: Int, raw: ByteArray) {
        if (!spec.direction.allowsGuestToHost()) return
        val payload = decodePayload(spec, sessionId, raw) ?: return
        HoplineUdpTunnels.hostListener(spec.channel)?.onPacket(sessionId, payload)
        if (spec.forwardHostToLocalhost) {
            val hs = hostSockets[spec.channel] ?: return
            val sock = hs.socket ?: return
            try {
                sock.send(DatagramPacket(payload, payload.size, hs.target))
            } catch (_: Exception) {
            }
        }
    }

    private fun handleClientIncoming(spec: UdpTunnelSpec, sessionId: Int, raw: ByteArray) {
        if (!spec.direction.allowsHostToGuest()) return
        val payload = decodePayload(spec, sessionId, raw) ?: return
        HoplineUdpTunnels.guestListener(spec.channel)?.onPacket(sessionId, payload)
        val gs = guestSockets[spec.channel] ?: return
        val sock = gs.socket ?: return
        val dest = gs.lastSender ?: return
        try {
            sock.send(DatagramPacket(payload, payload.size, dest))
        } catch (_: Exception) {
        }
    }

    private fun decodePayload(spec: UdpTunnelSpec, sessionId: Int, raw: ByteArray): ByteArray? {
        if (!spec.fragmented) return raw
        val key = (sessionId.toLong() shl 8) or (spec.channel.toLong() and 0xFFL)
        val reassembler = reassemblers.computeIfAbsent(key) { UdpFragmenter.Reassembler() }
        return reassembler.accept(raw)
    }

    private fun ensureGuestSocket(spec: UdpTunnelSpec) {
        val existing = guestSockets[spec.channel]
        if (existing != null && !existing.closed.get() && existing.socket?.isClosed == false) return
        val gs = GuestSocket(spec)
        val sock = try {
            DatagramSocket(null).apply {
                reuseAddress = true
                bind(InetSocketAddress(Loopback.V4, spec.port))
            }
        } catch (e: Exception) {
            Hopline.LOG.warn("UDP tunnel '{}': failed to bind 127.0.0.1:{}: {}", spec.id, spec.port, e.message)
            return
        }
        gs.socket = sock
        guestSockets[spec.channel] = gs
        val t = Thread({
            val buf = ByteArray(MAX_UDP_READ)
            val pkt = DatagramPacket(buf, buf.size)
            while (!gs.closed.get() && !sock.isClosed && !Thread.currentThread().isInterrupted) {
                try {
                    sock.receive(pkt)
                    val len = pkt.length
                    if (len <= 0) continue
                    gs.lastSender = pkt.socketAddress
                    val data = buf.copyOf(len)
                    sendFromGuest(spec.channel, data)
                } catch (_: SocketException) {
                    break
                } catch (_: Exception) {
                }
            }
        }, "Hopline-UDP-Guest-${spec.id}").apply { isDaemon = true }
        gs.thread = t
        t.start()
        Hopline.LOG.info("UDP tunnel '{}': guest listening on 127.0.0.1:{}", spec.id, spec.port)
    }

    private fun ensureHostForwardSocket(spec: UdpTunnelSpec) {
        val existing = hostSockets[spec.channel]
        if (existing != null && !existing.closed.get() && existing.socket?.isClosed == false) return
        val hs = HostForwardSocket(spec)
        val sock = try {
            DatagramSocket(InetSocketAddress(Loopback.V4, 0))
        } catch (e: Exception) {
            Hopline.LOG.warn("UDP tunnel '{}': failed to open host forward socket: {}", spec.id, e.message)
            return
        }
        hs.socket = sock
        hostSockets[spec.channel] = hs
        if (spec.direction.allowsHostToGuest()) {
            val t = Thread({
                val buf = ByteArray(MAX_UDP_READ)
                val pkt = DatagramPacket(buf, buf.size)
                while (!hs.closed.get() && !sock.isClosed && !Thread.currentThread().isInterrupted) {
                    try {
                        sock.receive(pkt)
                        val len = pkt.length
                        if (len <= 0) continue
                        val data = buf.copyOf(len)
                        sendFromHost(spec.channel, data, -1)
                    } catch (_: SocketException) {
                        break
                    } catch (_: Exception) {
                    }
                }
            }, "Hopline-UDP-Host-${spec.id}").apply { isDaemon = true }
            hs.thread = t
            t.start()
        }
    }

    private fun closeAllGuestSocketsLocked() {
        for (gs in guestSockets.values) closeGuestSocket(gs)
        guestSockets.clear()
    }

    private fun closeGuestSocket(gs: GuestSocket) {
        gs.closed.set(true)
        runCatching { gs.socket?.close() }
        gs.thread?.interrupt()
    }

    private fun closeAllHostSocketsLocked() {
        for (hs in hostSockets.values) {
            hs.closed.set(true)
            runCatching { hs.socket?.close() }
            hs.thread?.interrupt()
        }
        hostSockets.clear()
    }

    /** Test helper to reset all router sockets and bindings. */
    internal fun resetForTests() {
        synchronized(lock) {
            activeClient = null
            activeHost = null
            closeAllGuestSocketsLocked()
            closeAllHostSocketsLocked()
        }
        reassemblers.clear()
        relayPacers.clear()
    }
}
