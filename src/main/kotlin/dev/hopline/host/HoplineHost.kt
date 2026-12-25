package dev.hopline.host

import dev.hopline.util.readUtf8
import dev.hopline.util.writeUtf8
import com.google.gson.JsonObject
import dev.hopline.util.parseJson
import dev.hopline.Hopline
import dev.hopline.invite.HopInvite
import dev.hopline.invite.HopInviteCodec
import dev.hopline.p2p.P2pHost
import dev.hopline.transport.HostTransports
import dev.hopline.api.transport.HostedRoute
import dev.hopline.transport.Transport
import dev.hopline.api.transport.HoplineTransport
import dev.hopline.api.transport.HoplineTransports
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList

/**
 * Shares one running world: its LAN port reachable over LAN/UPnP ([HostTransports]) and P2P
 * ([P2pHost] without a cloud: join requests arrive through the relay and ntfy). At most one session.
 */
internal object HoplineHost {
    /** A world being shared. [server] identifies it; [transports] change as UPnP and P2P come up. */
    class Session internal constructor(
        server: Any,
        val worldName: String,
        val roomId: String,
        port: Int,
        hostTransports: HostTransports?,
    ) {
        @Volatile
        var server: Any = server
            internal set

        @Volatile
        var port: Int = port
            internal set

        @Volatile
        internal var hostTransports: HostTransports? = hostTransports

        @Volatile
        var prewarmed: Boolean = false
            internal set

        @Volatile
        internal var prewarmExpiresAtMs: Long = 0L

        @Volatile
        internal var prewarmFuture: CompletableFuture<String?>? = null

        @Volatile
        internal var p2pHost: P2pHost? = null

        @Volatile
        internal var p2pTransport: Transport? = null

        /** Set once an invite carrying the P2P offer was produced: from then on the relay must not move. */
        @Volatile
        internal var offerHandedOut: Boolean = false

        @Volatile
        var p2pFinished: Boolean = false
            internal set

        @Volatile
        internal var stopped = false

        /** True once the router (UPnP) answered or gave up. */
        @Volatile
        var upnpFinished: Boolean = false
            internal set

        /** Host sides of the registered [HoplineTransports], once each one started. */
        internal val hosted = CopyOnWriteArrayList<Pair<HoplineTransport, HostedRoute>>()

        /** True once every registered [HoplineTransport] started hosting or gave up. */
        @Volatile
        var providersFinished: Boolean = false
            internal set

        fun transports(): List<Transport> =
            (hostTransports?.current() ?: emptyList()) + listOfNotNull(p2pTransport) + providerTransports()

        private fun providerTransports(): List<Transport> = hosted.flatMap { (provider, host) ->
            runCatching { host.addresses() }.getOrDefault(emptyList()).take(MAX_ADDRESSES_PER_PROVIDER)
                .map { Transport(provider.type, it) }
        }

        /** Whether [provider] is hosting this world with at least one invite address. */
        internal fun isHostedBy(provider: HoplineTransport): Boolean =
            hosted.any { it.first === provider && runCatching { it.second.addresses().isNotEmpty() }.getOrDefault(false) }

        /** The current `hop1:` code, or null while no transport is known yet. Reading it does not count as sharing it. */
        fun inviteCode(): String? {
            val t = transports()
            if (t.isEmpty()) return null
            return HopInviteCodec.encode(HopInvite(worldName, roomId, t))
        }

        /**
         * Call when the code leaves Hopline's hands (copied, or shown unmasked): from then on the P2P offer in it
         * must keep working, so the relay is no longer switched. Merely opening the invite screen does not count.
         */
        fun markInviteShared() {
            if (p2pTransport != null) offerHandedOut = true
        }
    }

    private val lock = Any()

    @Volatile
    private var session: Session? = null

    @JvmStatic
    fun current(): Session? = session

    /**
     * Prewarms a P2P host session before the target world's [IntegratedServer] starts, returning a
     * `hop1:...` invite code that remains valid when [start] later adopts the session for the same
     * world.
     */
    fun prewarm(
        worldName: String,
        worldDir: Path,
        port: Int = 0,
        keyDir: Path,
        roomId: String? = null,
        ttlMs: Long = DEFAULT_PREWARM_TTL_MS,
    ): CompletableFuture<String?> {
        val room = roomId?.takeIf { it.isNotBlank() } ?: roomIdFor(worldDir)
        val now = System.currentTimeMillis()
        synchronized(lock) {
            val existing = session
            if (existing != null && existing.prewarmed && !existing.stopped &&
                existing.roomId == room && now < existing.prewarmExpiresAtMs
            ) {
                existing.prewarmExpiresAtMs = now + ttlMs.coerceAtLeast(MIN_PREWARM_TTL_MS)
                existing.prewarmFuture?.let { return it }
                existing.inviteCode()?.let { return CompletableFuture.completedFuture(it) }
            }
        }
        stop()
        val future = CompletableFuture<String?>()
        val s = Session(PREWARM_SERVER_TOKEN, worldName, room, port, null).apply {
            prewarmed = true
            prewarmExpiresAtMs = now + ttlMs.coerceAtLeast(MIN_PREWARM_TTL_MS)
            prewarmFuture = future
        }
        synchronized(lock) { session = s }
        Thread({
            val host = P2pHost(store = null, roomId = room, lanPort = port, keyFile = keyDir.resolve("p2p-key"), useUpnp = true)
            host.onRelayChanged = { s.p2pTransport = it }
            host.canSwitchRelay = { !s.offerHandedOut }
            val offer = try {
                host.start()
            } catch (e: Exception) {
                Hopline.LOG.warn("Failed to prewarm P2P host: {}", e.message)
                null
            }
            if (s.stopped || offer == null) {
                host.stop()
                s.p2pFinished = true
                future.complete(null)
            } else {
                s.p2pHost = host
                s.p2pTransport = offer
                s.offerHandedOut = true
                s.p2pFinished = true
                val code = s.inviteCode()
                future.complete(code)
                Hopline.LOG.info("Hopline: prewarmed P2P host for '{}' (room {})", worldName, room)
            }
        }, "Hopline-Host-Prewarm").apply { isDaemon = true }.start()
        return future
    }

    /** Stops the active session only if it is still in the prewarmed (unadopted) state. */
    @JvmStatic
    fun stopPrewarmed() {
        val shouldStop = synchronized(lock) { session?.prewarmed == true }
        if (shouldStop) stop()
    }

    /**
     * Starts sharing [server] (already open to LAN on [port]); returns the running session if it is
     * the same world, or adopts a prewarmed session for the same world without restarting P2P.
     * [worldDir] keeps the room id so the world's invite stays the same next time.
     */
    fun start(server: Any, worldName: String, worldDir: Path, port: Int, keyDir: Path): Session {
        val room = roomIdFor(worldDir)
        val adopted: Session? = synchronized(lock) {
            val existing = session
            if (existing != null && existing.server === server && existing.port == port) return existing
            if (existing != null && existing.prewarmed && !existing.stopped && existing.roomId == room) {
                existing.server = server
                existing.port = port
                existing.prewarmed = false
                existing.prewarmExpiresAtMs = 0L
                existing
            } else {
                null
            }
        }
        if (adopted != null) {
            adopted.p2pHost?.bindLanPort(port)
            val transports = HostTransports(port) { }
            adopted.hostTransports = transports
            transports.onUpnpFinished = { adopted.upnpFinished = true }
            transports.start()
            startProviders(adopted)
            Hopline.LOG.info("Hopline: adopted prewarmed P2P session for '{}' on port {}", worldName, port)
            return adopted
        }
        stop()
        val transports = HostTransports(port) { }
        val s = Session(server, worldName, room, port, transports)
        synchronized(lock) { session = s }
        transports.onUpnpFinished = { s.upnpFinished = true }
        transports.start()
        startProviders(s)
        Thread({
            val host = P2pHost(store = null, roomId = room, lanPort = port, keyFile = keyDir.resolve("p2p-key"), useUpnp = true)
            host.onRelayChanged = { s.p2pTransport = it }
            host.canSwitchRelay = { !s.offerHandedOut }
            val offer = try {
                host.start()
            } catch (e: Exception) {
                Hopline.LOG.warn("Failed to start P2P host: {}", e.message)
                null
            }
            if (s.stopped || offer == null) {
                host.stop()
            } else {
                s.p2pHost = host
                s.p2pTransport = offer
            }
            s.p2pFinished = true
            Hopline.LOG.info("Hopline: sharing '{}' ({} transport(s))", worldName, s.transports().size)
        }, "Hopline-Host-Start").apply { isDaemon = true }.start()
        return s
    }

    @JvmStatic
    fun stop() {
        val s = synchronized(lock) {
            val old = session
            session = null
            old
        } ?: return
        s.stopped = true
        try {
            s.prewarmFuture?.complete(null)
            s.p2pHost?.stop()
        } catch (e: Exception) {
            Hopline.LOG.warn("Hopline: P2P host stop failed: {}", e.message)
        }
        s.hostTransports?.stop()
        for ((provider, host) in s.hosted) {
            try {
                host.close()
            } catch (e: Throwable) {
                Hopline.LOG.warn("Hopline: {} host stop failed: {}", provider.displayName, e.toString())
            }
        }
        s.hosted.clear()
        Hopline.LOG.info("Hopline: stopped sharing '{}'", s.worldName)
    }

    /** Starts the host side of every registered [HoplineTransport] the host transport flag allows. */
    private fun startProviders(s: Session) {
        val only = dev.hopline.DevFlags.typeList(dev.hopline.DevFlags.HOST_TRANSPORTS)
        val providers = HoplineTransports.all().filter { only == null || it.type in only }
        if (providers.isEmpty()) {
            s.providersFinished = true
            return
        }
        Thread({
            for (provider in providers) {
                val host = try {
                    provider.startHosting(s.port)
                } catch (e: Throwable) {
                    Hopline.LOG.warn("Hopline: {} could not host: {}", provider.displayName, e.toString())
                    null
                } ?: continue
                if (s.stopped) {
                    runCatching { host.close() }
                    continue
                }
                s.hosted.add(provider to host)
                // stop() may have run between the check and the add.
                if (s.stopped && s.hosted.remove(provider to host)) runCatching { host.close() }
            }
            s.providersFinished = true
        }, "Hopline-Providers-Start").apply { isDaemon = true }.start()
    }

    /** The world's room id from `<world>/hopline.json`, created on first use. */
    fun roomIdFor(worldDir: Path): String {
        val file = worldDir.resolve(ROOM_FILE)
        try {
            if (Files.isRegularFile(file)) {
                val obj = parseJson(readUtf8(file)).asJsonObject
                val room = obj.get("room")?.asString
                if (room != null && runCatching { UUID.fromString(room) }.isSuccess) return room
            }
        } catch (e: Exception) {
            Hopline.LOG.warn("Hopline: unreadable {}, making a new room id: {}", ROOM_FILE, e.message)
        }
        val room = UUID.randomUUID().toString()
        try {
            val obj = JsonObject().apply { addProperty("room", room) }
            writeUtf8(file, obj.toString())
        } catch (e: Exception) {
            Hopline.LOG.warn("Hopline: could not save {}: {}", ROOM_FILE, e.message)
        }
        return room
    }

    const val ROOM_FILE = "hopline.json"
    private const val DEFAULT_PREWARM_TTL_MS = 90_000L
    private const val MIN_PREWARM_TTL_MS = 5_000L
    private val PREWARM_SERVER_TOKEN = Any()

    /** Keeps invites under [dev.hopline.invite.HopInviteCodec]'s transport limit. */
    private const val MAX_ADDRESSES_PER_PROVIDER = 2
}
