package lol.tolerance.android.scoring

import kotlinx.coroutines.runBlocking
import lol.tolerance.android.extraction.Platform
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.OutputStream
import java.net.ServerSocket
import kotlin.concurrent.thread
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * [ClaudeClient] through the real Anthropic SDK, against a local server that answers like
 * the Messages API's streaming endpoint. Robolectric only supplies android.util.Log.
 */
@RunWith(RobolectricTestRunner::class)
class ClaudeClientTest {

    private val server = ServerSocket(0)
    @Volatile private var requestBody = ""
    @Volatile private var requestKey: String? = null

    @After
    fun stop() = server.close()

    private fun client() = ClaudeClient({ "sk-ant-test" }, baseUrl = "http://127.0.0.1:${server.localPort}")

    /**
     * Answers every request (the SDK retries some errors): reads it, then lets [respond] write
     * the response. The connection closes after, which ends a streamed body.
     */
    private fun answer(respond: (OutputStream) -> Unit) {
        thread(isDaemon = true) {
            while (!server.isClosed) serveOne(respond)
        }
    }

    private fun serveOne(respond: (OutputStream) -> Unit) {
        val accepted = try { server.accept() } catch (_: Exception) { return }
        accepted.use { socket ->
            val input = socket.getInputStream()
            // Headers are ASCII; the body is read as bytes, since Content-Length counts bytes
            fun line(): String = buildString {
                while (true) {
                    val c = input.read()
                    if (c < 0 || c == '\n'.code) break
                    if (c != '\r'.code) append(c.toChar())
                }
            }
            val headers = generateSequence { line() }.takeWhile { it.isNotEmpty() }.toList()
            // The SDK sends any key it's given as a bearer token
            requestKey = headers.firstOrNull { it.startsWith("authorization:", ignoreCase = true) }
                ?.substringAfter(':')?.trim()?.removePrefix("Bearer ")
            val length = headers.firstOrNull { it.startsWith("content-length:", ignoreCase = true) }
                ?.substringAfter(':')?.trim()?.toInt() ?: 0
            val body = ByteArray(length)
            var n = 0
            while (n < length) n += input.read(body, n, length - n).also { if (it < 0) return }
            requestBody = String(body, Charsets.UTF_8)
            respond(socket.getOutputStream())
        }
    }

    private fun status(out: OutputStream, code: Int, contentType: String, body: String? = null) {
        val head = "HTTP/1.1 $code X\r\nContent-Type: $contentType\r\nConnection: close\r\n" +
            (body?.let { "Content-Length: ${it.toByteArray().size}\r\n" } ?: "") + "\r\n"
        out.write(head.toByteArray())
        body?.let { out.write(it.toByteArray()) }
        out.flush()
    }

    private fun posts(vararg ids: String) =
        ids.map { ScoringSpec.Post(id = it, platform = Platform.TWITTER, text = "post $it", source = "@someone") }

    private fun event(type: String, data: String) = "event: $type\ndata: $data\n\n"

    private fun textDelta(text: String) = event(
        "content_block_delta",
        """{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":${quote(text)}}}""",
    )

    private fun quote(s: String) = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

    /** Streams [firstPart], waits for [between] (up to 5s), then streams [rest]. */
    private fun serve(firstPart: List<String>, rest: List<String>, between: () -> Unit = {}) {
        answer { out ->
            status(out, 200, "text/event-stream")
            val start = """{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant",""" +
                """"model":"claude-haiku-5-5","content":[],"stop_reason":null,"stop_sequence":null,""" +
                """"usage":{"input_tokens":120,"output_tokens":1,"cache_read_input_tokens":900,"cache_creation_input_tokens":0}}}"""
            out.write(event("message_start", start).toByteArray())
            out.write(event("content_block_start", """{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}""").toByteArray())
            firstPart.forEach { out.write(textDelta(it).toByteArray()) }
            out.flush()
            between()
            rest.forEach { out.write(textDelta(it).toByteArray()) }
            out.write(event("content_block_stop", """{"type":"content_block_stop","index":0}""").toByteArray())
            out.write(event("message_delta", """{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":60}}""").toByteArray())
            out.write(event("message_stop", """{"type":"message_stop"}""").toByteArray())
            out.flush()
        }
    }

    @Test
    fun eachResultArrivesBeforeTheReplyEnds() = runBlocking {
        val firstArrived = CountDownLatch(1)
        var releasedByFirstResult = false
        serve(
            firstPart = listOf("{\"results\": [{\"id\": \"a\", \"hook\": 8, \"effort\": 1, \"pull\": 7, ", "\"value\": 2, \"score\": 8, \"reason\": \"cute\"},"),
            rest = listOf(" {\"id\": \"b\", \"score\": 2, \"reason\": \"dense {explainer}\"}, ", "{\"id\": \"c\", \"score\": 5}]}"),
            between = { releasedByFirstResult = firstArrived.await(5, TimeUnit.SECONDS) },
        )
        val seen = mutableListOf<String>()
        val results = client().scoreBatch(posts("a", "b", "c")) { result ->
            seen += result.postId
            firstArrived.countDown()
        }

        // The server held the rest of the reply until post a's result was handed over
        assertTrue("post a's result only came at the end", releasedByFirstResult)
        assertEquals(listOf("a", "b", "c"), seen)
        assertEquals(setOf("a", "b", "c"), results.keys)
        assertEquals(8, results.getValue("a").score)
        assertEquals(ScoringSpec.Dims(8, 1, 7, 2), results.getValue("a").dims)
        assertEquals("dense {explainer}", results.getValue("b").reason)
        // Cost from the reported usage: (120 × 0.1 + 900 × 0.01 + 60 × 0.5) / 1M, over 3 posts
        assertEquals(51.0 / 1_000_000 / 3, results.getValue("a").cost, 1e-12)
    }

    @Test
    fun requestHasTheCachedRubricAndNoThinking() = runBlocking {
        serve(firstPart = listOf("{\"results\": [{\"id\": \"a\", \"score\": 3}]}"), rest = emptyList())
        client().scoreBatch(posts("a"))

        assertEquals("sk-ant-test", requestKey)
        assertTrue(requestBody, requestBody.contains("\"model\":\"claude-haiku-5-5\""))
        assertTrue(requestBody, requestBody.contains("\"stream\":true"))
        assertTrue(requestBody, requestBody.contains("\"thinking\":{\"type\":\"disabled\"}"))
        assertTrue(requestBody, requestBody.contains("\"cache_control\":{\"type\":\"ephemeral\"}"))
        assertTrue(requestBody, requestBody.contains("Measure CHEAP PAYOFF"))
        // Haiku 5.5 rejects non-default sampling settings
        assertFalse(requestBody, requestBody.contains("temperature"))
        // A one-post batch is padded with the calibration posts, whose results are dropped
        assertTrue(requestBody, requestBody.contains("calibration-1"))
    }

    @Test
    fun calibrationResultsAreNotPassedOn() = runBlocking {
        serve(
            firstPart = listOf("{\"results\": [{\"id\": \"a\", \"score\": 3}, {\"id\": \"calibration-1\", \"score\": 2}, ",
                "{\"id\": \"calibration-2\", \"score\": 10}]}"),
            rest = emptyList(),
        )
        val seen = mutableListOf<String>()
        val results = client().scoreBatch(posts("a")) { seen += it.postId }
        assertEquals(listOf("a"), seen)
        assertEquals(setOf("a"), results.keys)
    }

    @Test
    fun aRefusedKeyIsReportedAsSuch() = runBlocking {
        answer { out ->
            status(out, 401, "application/json", """{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}""")
        }
        try {
            client().scoreBatch(posts("a"))
            fail("expected KeyRefusedException")
        } catch (e: KeyRefusedException) {
            assertEquals(401, e.status)
        }
    }

    @Test
    fun aServerErrorLeavesPostsUnscoredWithoutBlamingTheKey() = runBlocking {
        answer { out ->
            status(out, 529, "application/json", """{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}""")
        }
        assertTrue(client().scoreBatch(posts("a")).isEmpty())
    }
}
