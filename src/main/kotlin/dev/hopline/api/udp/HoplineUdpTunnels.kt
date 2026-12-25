package dev.hopline.api.udp

import dev.hopline.HookRegistration
import dev.hopline.p2p.UdpTunnelRouter
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Traffic direction of an optional P2P UDP tunnel.
 */
enum class UdpDirection(val wireCode: String) {
    /** Guest(s) send UDP packets to the host (e.g. Resolume video). */
    GUEST_TO_HOST("g2h"),

    /** Host sends UDP packets to subscribed guests. */
    HOST_TO_GUEST("h2g"),

    /** Both directions (e.g. Art-Net DMX + ArtPoll/ArtPollReply). */
    BIDIRECTIONAL("bi"),
    ;

    fun allowsGuestToHost(): Boolean = this == GUEST_TO_HOST || this == BIDIRECTIONAL

    fun allowsHostToGuest(): Boolean = this == HOST_TO_GUEST || this == BIDIRECTIONAL

    companion object {
        @JvmStatic
        fun fromWire(code: String?): UdpDirection = when (code) {
            "h2g" -> HOST_TO_GUEST
            "bi" -> BIDIRECTIONAL
            else -> GUEST_TO_HOST
        }
    }
}

/**
 * Definition of an optional P2P UDP tunnel carried over [dev.hopline.p2p.P2pEngine] datagram
 * channels `2..7` (channels `0` and `1` are reserved for voice mods).
 */
data class UdpTunnelSpec @JvmOverloads constructor(
    val id: String,
    val port: Int,
    val channel: Int,
    val direction: UdpDirection = UdpDirection.GUEST_TO_HOST,
    val fragmented: Boolean = false,
    val allowRelay: Boolean = true,
    val maxRelayBytesPerSec: Int = 64 * 1024,
    val bindGuestSocket: Boolean = true,
    val forwardHostToLocalhost: Boolean = true,
)

/**
 * Callback for in-process UDP tunnel delivery (optional alternative to loopback sockets).
 */
fun interface UdpPacketListener {
    fun onPacket(sessionId: Int, data: ByteArray)
}

/**
 * Persistent registry for optional P2P UDP tunnels (such as Art-Net on UDP 6454 and Resolume on
 * UDP 6455). Disabled by default unless registered by a mod (e.g. StageCraft) or enabled via
 * `-Dhopline.udp.tunnels=artnet,resolume`.
 *
 * Registrations and guest-side local sockets survive world leaves and SwapCraft host migrations.
 */
object HoplineUdpTunnels {
    const val ARTNET_ID = "artnet"
    const val ARTNET_PORT = 6454
    const val ARTNET_CHANNEL = 2

    const val RESOLUME_ID = "resolume"
    const val RESOLUME_PORT = 6455
    const val RESOLUME_CHANNEL = 3

    const val MIN_CHANNEL = 2
    const val MAX_CHANNEL = 7
    const val PROPERTY_TUNNELS = "hopline.udp.tunnels"

    private val specs = CopyOnWriteArrayList<UdpTunnelSpec>()
    private val hostListeners = ConcurrentHashMap<Int, UdpPacketListener>()
    private val guestListeners = ConcurrentHashMap<Int, UdpPacketListener>()
    private val propertyApplied = AtomicBoolean(false)

    @JvmStatic
    fun artNetSpec(): UdpTunnelSpec = UdpTunnelSpec(
        id = ARTNET_ID,
        port = ARTNET_PORT,
        channel = ARTNET_CHANNEL,
        direction = UdpDirection.BIDIRECTIONAL,
        fragmented = false,
        allowRelay = true,
        maxRelayBytesPerSec = 48 * 1024,
        bindGuestSocket = true,
        forwardHostToLocalhost = true,
    )

    @JvmStatic
    fun resolumeSpec(): UdpTunnelSpec = UdpTunnelSpec(
        id = RESOLUME_ID,
        port = RESOLUME_PORT,
        channel = RESOLUME_CHANNEL,
        direction = UdpDirection.GUEST_TO_HOST,
        fragmented = true,
        allowRelay = true,
        maxRelayBytesPerSec = 96 * 1024,
        bindGuestSocket = true,
        forwardHostToLocalhost = true,
    )

    /** Registers [spec] if its channel (`2..7`) and id are valid and not already taken. */
    @JvmStatic
    fun register(spec: UdpTunnelSpec): HookRegistration {
        ensurePropertyLoaded()
        require(spec.id.isNotBlank()) { "UDP tunnel id must not be blank" }
        require(spec.port in 1..65535) { "UDP tunnel port out of range: ${spec.port}" }
        require(spec.channel in MIN_CHANNEL..MAX_CHANNEL) {
            "UDP tunnel channel must be in $MIN_CHANNEL..$MAX_CHANNEL, got ${spec.channel}"
        }
        synchronized(specs) {
            require(specs.none { it.id == spec.id || it.channel == spec.channel }) {
                "Duplicate UDP tunnel id '${spec.id}' or channel ${spec.channel}"
            }
            specs.add(spec)
        }
        UdpTunnelRouter.onRegistryChanged()
        return HookRegistration {
            val removed = synchronized(specs) { specs.remove(spec) }
            if (removed) UdpTunnelRouter.onRegistryChanged()
        }
    }

    /** Convenience helper that registers the standard Art-Net (6454) and Resolume (6455) tunnels. */
    @JvmStatic
    fun enableStageCraftDefaults(): List<HookRegistration> {
        ensurePropertyLoaded()
        val regs = ArrayList<HookRegistration>(2)
        if (forId(ARTNET_ID) == null && forChannel(ARTNET_CHANNEL) == null) {
            regs.add(register(artNetSpec()))
        }
        if (forId(RESOLUME_ID) == null && forChannel(RESOLUME_CHANNEL) == null) {
            regs.add(register(resolumeSpec()))
        }
        return regs
    }

    @JvmStatic
    fun all(): List<UdpTunnelSpec> {
        ensurePropertyLoaded()
        return specs.toList()
    }

    @JvmStatic
    fun forId(id: String): UdpTunnelSpec? {
        ensurePropertyLoaded()
        return specs.firstOrNull { it.id == id }
    }

    @JvmStatic
    fun forChannel(channel: Int): UdpTunnelSpec? {
        ensurePropertyLoaded()
        return specs.firstOrNull { it.channel == channel }
    }

    /** Optional in-process listener on the host for packets arriving from remote guests. */
    @JvmStatic
    fun setHostListener(channel: Int, listener: UdpPacketListener?): HookRegistration {
        if (listener == null) {
            hostListeners.remove(channel)
            return HookRegistration { }
        }
        hostListeners[channel] = listener
        return HookRegistration { hostListeners.remove(channel, listener) }
    }

    /** Optional in-process listener on a guest for packets arriving from the host. */
    @JvmStatic
    fun setGuestListener(channel: Int, listener: UdpPacketListener?): HookRegistration {
        if (listener == null) {
            guestListeners.remove(channel)
            return HookRegistration { }
        }
        guestListeners[channel] = listener
        return HookRegistration { guestListeners.remove(channel, listener) }
    }

    internal fun hostListener(channel: Int): UdpPacketListener? = hostListeners[channel]

    internal fun guestListener(channel: Int): UdpPacketListener? = guestListeners[channel]

    /** Sends a packet from the active guest to the host over [channel]. */
    @JvmStatic
    fun sendFromGuest(channel: Int, data: ByteArray): Boolean =
        UdpTunnelRouter.sendFromGuest(channel, data)

    /** Sends a packet from the active host to subscribed guest(s) over [channel] (`-1` = all). */
    @JvmStatic
    @JvmOverloads
    fun sendFromHost(channel: Int, data: ByteArray, sessionId: Int = -1): Boolean =
        UdpTunnelRouter.sendFromHost(channel, data, sessionId)

    private fun ensurePropertyLoaded() {
        if (!propertyApplied.compareAndSet(false, true)) return
        val raw = System.getProperty(PROPERTY_TUNNELS)?.trim().orEmpty()
        if (raw.isEmpty()) return
        for (token in raw.split(',')) {
            when (token.trim().lowercase()) {
                ARTNET_ID -> if (specs.none { it.id == ARTNET_ID || it.channel == ARTNET_CHANNEL }) {
                    specs.add(artNetSpec())
                }
                RESOLUME_ID -> if (specs.none { it.id == RESOLUME_ID || it.channel == RESOLUME_CHANNEL }) {
                    specs.add(resolumeSpec())
                }
            }
        }
    }
}
