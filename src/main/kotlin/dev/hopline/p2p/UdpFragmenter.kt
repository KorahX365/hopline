package dev.hopline.p2p

/**
 * Unreliable fragmentation and reassembly for P2P UDP tunnel datagrams larger than
 * [P2pEngine.MAX_DATAGRAM_PAYLOAD] (such as Resolume/StageCraft video frames up to ~64 KB).
 *
 * Wire header (8 bytes): `[0x55, 0x01, msgId(4B BE), chunkIdx(1B), totalChunks(1B)]`.
 * Any missing chunk drops the entire frame without retransmission.
 */
internal object UdpFragmenter {
    const val MAGIC: Byte = 0x55
    const val VERSION: Byte = 0x01
    const val HEADER_SIZE = 8
    const val MAX_CHUNK_PAYLOAD = P2pEngine.MAX_DATAGRAM_PAYLOAD - HEADER_SIZE
    const val MAX_CHUNKS = 255
    const val MAX_FRAME_SIZE = MAX_CHUNK_PAYLOAD * MAX_CHUNKS

    fun fragment(msgId: Int, data: ByteArray): List<ByteArray> {
        if (data.isEmpty() || data.size > MAX_FRAME_SIZE) return emptyList()
        val totalChunks = (data.size + MAX_CHUNK_PAYLOAD - 1) / MAX_CHUNK_PAYLOAD
        if (totalChunks > MAX_CHUNKS) return emptyList()
        val out = ArrayList<ByteArray>(totalChunks)
        var offset = 0
        for (idx in 0 until totalChunks) {
            val len = minOf(MAX_CHUNK_PAYLOAD, data.size - offset)
            val pkt = ByteArray(HEADER_SIZE + len)
            pkt[0] = MAGIC
            pkt[1] = VERSION
            pkt[2] = ((msgId ushr 24) and 0xFF).toByte()
            pkt[3] = ((msgId ushr 16) and 0xFF).toByte()
            pkt[4] = ((msgId ushr 8) and 0xFF).toByte()
            pkt[5] = (msgId and 0xFF).toByte()
            pkt[6] = (idx and 0xFF).toByte()
            pkt[7] = (totalChunks and 0xFF).toByte()
            System.arraycopy(data, offset, pkt, HEADER_SIZE, len)
            out.add(pkt)
            offset += len
        }
        return out
    }

    class Reassembler(
        private val maxInFlight: Int = 8,
        private val frameTtlMs: Long = 250L,
    ) {
        private class PendingFrame(
            val totalChunks: Int,
            val createdAtMs: Long,
        ) {
            val chunks = arrayOfNulls<ByteArray>(totalChunks)
            var received = 0
            var totalBytes = 0
        }

        private val inFlight = LinkedHashMap<Int, PendingFrame>()

        @Synchronized
        fun accept(packet: ByteArray, nowMs: Long = System.currentTimeMillis()): ByteArray? {
            if (packet.size <= HEADER_SIZE) return null
            if (packet[0] != MAGIC || packet[1] != VERSION) return null
            val msgId = ((packet[2].toInt() and 0xFF) shl 24) or
                ((packet[3].toInt() and 0xFF) shl 16) or
                ((packet[4].toInt() and 0xFF) shl 8) or
                (packet[5].toInt() and 0xFF)
            val chunkIdx = packet[6].toInt() and 0xFF
            val totalChunks = packet[7].toInt() and 0xFF
            if (totalChunks !in 1..MAX_CHUNKS || chunkIdx !in 0 until totalChunks) return null

            val payload = packet.copyOfRange(HEADER_SIZE, packet.size)
            if (totalChunks == 1) {
                inFlight.remove(msgId)
                return payload
            }

            sweepExpired(nowMs)

            var frame = inFlight[msgId]
            if (frame == null) {
                while (inFlight.size >= maxInFlight) {
                    val oldestKey = inFlight.keys.firstOrNull() ?: break
                    inFlight.remove(oldestKey)
                }
                frame = PendingFrame(totalChunks, nowMs)
                inFlight[msgId] = frame
            } else if (frame.totalChunks != totalChunks) {
                inFlight.remove(msgId)
                return null
            }

            if (frame.chunks[chunkIdx] == null) {
                frame.chunks[chunkIdx] = payload
                frame.received++
                frame.totalBytes += payload.size
            }

            if (frame.received == frame.totalChunks) {
                inFlight.remove(msgId)
                val assembled = ByteArray(frame.totalBytes)
                var pos = 0
                for (c in frame.chunks) {
                    val part = c ?: return null
                    System.arraycopy(part, 0, assembled, pos, part.size)
                    pos += part.size
                }
                return assembled
            }
            return null
        }

        private fun sweepExpired(nowMs: Long) {
            if (inFlight.isEmpty()) return
            val iter = inFlight.entries.iterator()
            while (iter.hasNext()) {
                if (nowMs - iter.next().value.createdAtMs > frameTtlMs) {
                    iter.remove()
                }
            }
        }
    }
}
