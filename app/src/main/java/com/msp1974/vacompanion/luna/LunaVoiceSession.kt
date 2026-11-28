package com.msp1974.vacompanion.luna

import android.util.Base64
import com.msp1974.vacompanion.satellite.SatelliteMediaManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import com.msp1974.vacompanion.BuildConfig
import okhttp3.Dns
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import timber.log.Timber
import java.net.InetAddress
import java.net.UnknownHostException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * One spoken exchange with Luna, in place of the Assist pipeline: after the wake word the device
 * places a call on the Luna server, streams the microphone to it (PCM16 mono 16 kHz, the format
 * the microphone already produces) and plays Luna's voice as it arrives. The server relays both
 * ways to Gemini Live, so speech is recognised and answered while it streams, with no separate
 * speech-to-text, agent and text-to-speech steps.
 *
 * The microphone is not sent while Luna's voice plays: the device has no echo cancellation fed
 * with its own output, so Luna would hear herself. Saying the wake word still interrupts her.
 *
 * [onEnd] runs once. `failedToStart` is true when no audio was exchanged (server unreachable,
 * busy, out of daily time): the caller can then fall back to the Assist pipeline with [audio]
 * intact, since it is only read once the call is up.
 */
class LunaVoiceSession(
    private val scope: CoroutineScope,
    private val baseUrl: String,
    private val token: String,
    private val audio: Flow<ShortArray>,
    private val voicePlayer: SatelliteMediaManager.VoiceManager,
    private val onEnd: (reason: String, failedToStart: Boolean) -> Unit,
) {
    private val client = OkHttpClient.Builder()
        .dns(fallbackDns)
        .connectTimeout(3, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(15, TimeUnit.SECONDS)
        .build()
    private val ended = AtomicBoolean(false)
    private var socket: WebSocket? = null
    private var micJob: Job? = null
    private var playerJob: Job? = null
    private val playback = Channel<ByteArray>(Channel.UNLIMITED)
    @Volatile private var started = false
    @Volatile private var playerRate = 0
    /** When the voice already queued will have finished playing, in elapsed wall-clock ms. */
    @Volatile private var speechEndsAt = 0L

    fun start() {
        scope.launch(Dispatchers.IO) {
            val callId = try {
                placeCall()
            } catch (e: Exception) {
                Timber.w("Luna: could not place the call: ${e.message}")
                finish("call refused: ${e.message}")
                return@launch
            }
            val wsUrl = baseUrl.trimEnd('/').replaceFirst(Regex("^http"), "ws") + "/v1/calls/$callId/audio"
            val request = Request.Builder().url(wsUrl).header("Authorization", "Bearer $token").build()
            socket = client.newWebSocket(request, listener)
        }
    }

    /** Hangs up from this side (another wake word, a stop word, the satellite stopping). */
    fun stop() {
        socket?.send(buildJsonObject { put("type", "hangup") }.toString())
        playback.close()
        voicePlayer.forceStop()
        // Stopped on purpose: never a reason to fall back to the Assist pipeline.
        finish("stopped on the device", failedToStart = false)
    }

    private fun placeCall(): String {
        val request = Request.Builder()
            .url(baseUrl.trimEnd('/') + "/v1/calls")
            .header("Authorization", "Bearer $token")
            .post("{}".toRequestBody("application/json".toMediaType()))
            .build()
        client.newCall(request).execute().use { response ->
            val body = response.body?.string().orEmpty()
            if (!response.isSuccessful) error("HTTP ${response.code} $body")
            return Json.parseToJsonElement(body).jsonObject["id"]!!.jsonPrimitive.content
        }
    }

    private val listener = object : WebSocketListener() {
        override fun onMessage(webSocket: WebSocket, text: String) {
            val frame = try {
                Json.parseToJsonElement(text).jsonObject
            } catch (_: Exception) {
                return
            }
            when (frame["type"]?.jsonPrimitive?.content) {
                "ready" -> onReady()
                "audio" -> onAudio(frame)
                "interrupted" -> onInterrupted()
                "transcript" -> Timber.i("Luna transcript (${frame["role"]?.jsonPrimitive?.content}): ${frame["text"]?.jsonPrimitive?.content}")
                "end" -> scope.launch { drainThenFinish(frame["reason"]?.jsonPrimitive?.content ?: "ended") }
            }
        }

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
            Timber.w("Luna: audio link failed: ${t.message}")
            finish("audio link failed: ${t.message}")
        }

        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
            scope.launch { drainThenFinish("closed ($reason)") }
        }
    }

    private fun onReady() {
        started = true
        micJob = scope.launch(Dispatchers.IO) {
            audio.collect { frame ->
                if (System.currentTimeMillis() < speechEndsAt + MIC_RESUME_AFTER_SPEECH_MS) return@collect
                socket?.send(buildJsonObject { put("type", "audio"); put("data", encode(frame)) }.toString())
            }
        }
        playerJob = scope.launch(Dispatchers.IO) {
            for (chunk in playback) voicePlayer.writeData(chunk)
        }
    }

    private fun onAudio(frame: JsonObject) {
        val data = Base64.decode(frame["data"]?.jsonPrimitive?.content ?: return, Base64.NO_WRAP)
        val rate = Regex("rate=(\\d+)").find(frame["mime"]?.jsonPrimitive?.content.orEmpty())?.groupValues?.get(1)?.toInt() ?: 24_000
        if (playerRate != rate) {
            openPlayer(rate)
            playerRate = rate
        }
        val now = System.currentTimeMillis()
        speechEndsAt = maxOf(speechEndsAt, now) + data.size * 1000L / 2 / rate
        playback.trySend(data)
    }

    private fun onInterrupted() {
        while (playback.tryReceive().isSuccess) { /* dropped */ }
        voicePlayer.forceStop()
        playerRate = 0
        speechEndsAt = 0
    }

    private fun openPlayer(rate: Int) {
        voicePlayer.start()
        // The player service starts asynchronously; the first chunks wait in [playback].
        repeat(20) {
            if (voicePlayer.isRunning()) return@repeat
            Thread.sleep(25)
        }
        voicePlayer.play(rate, 2, 1)
    }

    private suspend fun drainThenFinish(reason: String) {
        withTimeoutOrNull(30.seconds) {
            while (System.currentTimeMillis() < speechEndsAt) delay(100.milliseconds)
        }
        finish(reason)
    }

    private fun finish(reason: String, failedToStart: Boolean = !started) {
        if (!ended.compareAndSet(false, true)) return
        Timber.i("Luna session ended: $reason")
        micJob?.cancel()
        playback.close()
        playerJob?.cancel()
        socket?.close(1000, "done")
        if (playerRate != 0) voicePlayer.flush()
        client.dispatcher.executorService.shutdown()
        onEnd(reason, failedToStart)
    }

    companion object {
        /**
         * The device may use a resolver that does not know the Luna host (an ISP box instead of
         * the LAN DNS): then connect to the address given at build time, keeping the host name for
         * TLS and routing.
         */
        private val fallbackDns = Dns { host ->
            try {
                Dns.SYSTEM.lookup(host)
            } catch (e: UnknownHostException) {
                if (BuildConfig.LUNA_HOST_IP.isEmpty()) throw e
                listOf(InetAddress.getByName(BuildConfig.LUNA_HOST_IP))
            }
        }

        /** Room echo and the speaker's tail after Luna's voice, kept out of the microphone. */
        private const val MIC_RESUME_AFTER_SPEECH_MS = 400L

        fun encode(frame: ShortArray): String {
            val bytes = ByteBuffer.allocate(frame.size * 2).order(ByteOrder.LITTLE_ENDIAN)
            bytes.asShortBuffer().put(frame)
            return Base64.encodeToString(bytes.array(), Base64.NO_WRAP)
        }
    }
}
