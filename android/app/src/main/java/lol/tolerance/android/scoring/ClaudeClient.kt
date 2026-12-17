package lol.tolerance.android.scoring

import android.util.Log
import com.anthropic.client.AnthropicClient
import com.anthropic.client.okhttp.AnthropicOkHttpClient
import com.anthropic.errors.AnthropicServiceException
import com.anthropic.errors.PaymentRequiredException
import com.anthropic.errors.PermissionDeniedException
import com.anthropic.errors.UnauthorizedException
import com.anthropic.models.messages.CacheControlEphemeral
import com.anthropic.models.messages.MessageCreateParams
import com.anthropic.models.messages.TextBlockParam
import com.anthropic.models.messages.ThinkingConfigDisabled
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import lol.tolerance.android.BuildConfig
import lol.tolerance.android.api.KeyStore
import java.time.Duration

/**
 * Scores posts with Claude through Anthropic's own API, using the user's Anthropic key
 * (Settings → Scoring API → Claude API key). Same model, rubric and reply format as the
 * OpenRouter path, with three changes for speed:
 *
 * - no OpenRouter hop in between;
 * - the rubric goes first, as the system prompt, so Anthropic caches it across batches;
 * - the reply is streamed, and each post's result is handed to [scoreBatch]'s `onResult` the
 *   moment its JSON object closes, so covers lift one by one instead of all at the end.
 */
class ClaudeClient(
    private val apiKey: () -> String?,
    // Tests point this at a local server
    private val baseUrl: String? = null,
) {
    constructor(keyStore: KeyStore) : this({ keyStore.claudeApiKey })


    private var client: AnthropicClient? = null
    private var clientKey: String? = null

    /** One client per key, reused so its connection pool stays warm between batches. */
    @Synchronized
    private fun clientFor(key: String): AnthropicClient {
        client?.takeIf { clientKey == key }?.let { return it }
        client?.close()
        return AnthropicOkHttpClient.builder()
            .apiKey(key)
            .apply { baseUrl?.let { baseUrl(it) } }
            // A cover waits on this call: fail fast and let the post go unscored rather than
            // retry for long
            .maxRetries(1)
            .timeout(Duration.ofSeconds(30))
            .build()
            .also { client = it; clientKey = key }
    }

    /**
     * Score a batch of posts in one streamed call, padded with calibration posts when small.
     * [onResult] is called (on this IO thread) for each post as soon as its result arrives.
     * Returns every result, with cost filled in; posts the model skipped are missing.
     * @throws KeyRefusedException when the key is invalid, lacks permission or is out of credit
     */
    suspend fun scoreBatch(
        posts: List<ScoringSpec.Post>,
        themes: List<ScoringSpec.Theme> = emptyList(),
        onResult: (ScoreResult) -> Unit = {},
    ): Map<String, ScoreResult> = withContext(Dispatchers.IO) {
        if (posts.isEmpty()) return@withContext emptyMap()
        val key = apiKey()
        if (key.isNullOrBlank()) {
            Log.w(TAG, "No Claude API key configured")
            return@withContext emptyMap()
        }

        val params = MessageCreateParams.builder()
            .model(MODEL)
            // A 10-post batch with sub-ratings needs well over 1000 tokens
            .maxTokens(8000L)
            .systemOfTextBlockParams(listOf(
                TextBlockParam.builder()
                    .text(ScoringSpec.systemPrompt(adNote = BuildConfig.AD_BLOCKING))
                    .cacheControl(CacheControlEphemeral.builder().build())
                    .build()
            ))
            // Scoring doesn't need thinking, and it would hold up the first result
            .thinking(ThinkingConfigDisabled.builder().build())
            .addUserMessage(ScoringSpec.userPrompt(ScoringSpec.withCalibration(posts), themes))
            .build()

        val results = LinkedHashMap<String, ScoreResult>()
        val reply = StringBuilder()
        var seen = 0 // result objects so far, calibration ones included: the position fallback
        val stream = ResultStream { json ->
            val index = seen++
            ScoreResults.toResult(ScoreResults.parseItem(json), index, posts, cost = 0.0)
                ?.takeIf { it.postId !in results }
                ?.let { results[it.postId] = it; onResult(it) }
        }
        var inputTokens = 0L
        var cachedTokens = 0L
        var outputTokens = 0L
        val started = System.nanoTime()
        var firstResultMs = -1L

        try {
            clientFor(key).messages().createStreaming(params).use { response ->
                response.stream().forEach { event ->
                    event.messageStart().ifPresent { start ->
                        val usage = start.message().usage()
                        inputTokens = usage.inputTokens()
                        cachedTokens = usage.cacheReadInputTokens().orElse(0L)
                    }
                    event.contentBlockDelta().ifPresent { delta ->
                        delta.delta().text().ifPresent { text ->
                            reply.append(text.text())
                            val before = results.size
                            stream.append(text.text())
                            if (firstResultMs < 0 && results.size > before) {
                                firstResultMs = (System.nanoTime() - started) / 1_000_000
                            }
                        }
                    }
                    event.messageDelta().ifPresent { delta ->
                        outputTokens = delta.usage().outputTokens()
                        delta.delta().stopReason().ifPresent { reason ->
                            if (reason.asString() != "end_turn") Log.w(TAG, "Reply stopped early: ${reason.asString()}")
                        }
                    }
                }
            }
        } catch (e: UnauthorizedException) {
            throw KeyRefusedException(e.statusCode())
        } catch (e: PermissionDeniedException) {
            throw KeyRefusedException(e.statusCode())
        } catch (e: PaymentRequiredException) {
            throw KeyRefusedException(e.statusCode())
        } catch (e: AnthropicServiceException) {
            // Rate limits, overload, bad requests: say nothing about the key. Keep what arrived.
            Log.w(TAG, "API error ${e.statusCode()}: ${e.message}")
        } catch (e: Exception) {
            Log.e(TAG, "Scoring failed", e)
        }

        // No result objects streamed out (an unexpected reply shape): read the whole reply
        if (results.isEmpty() && reply.isNotEmpty()) {
            ScoreResults.parseItems(reply.toString())?.forEachIndexed { i, item ->
                ScoreResults.toResult(item, i, posts, cost = 0.0)?.let { results[it.postId] = it; onResult(it) }
            }
        }

        val totalMs = (System.nanoTime() - started) / 1_000_000
        Log.i(TAG, "${results.size}/${posts.size} scored: first after ${firstResultMs}ms, all after ${totalMs}ms " +
            "(input $inputTokens + $cachedTokens cached, output $outputTokens tokens)")

        val cost = (inputTokens * COST_PER_M_INPUT + cachedTokens * COST_PER_M_CACHED + outputTokens * COST_PER_M_OUTPUT) /
            1_000_000.0
        val costPerPost = cost / posts.size
        results.mapValues { (_, r) -> r.copy(cost = costPerPost) }
    }

    /** Whether Anthropic accepts [apiKey], without spending anything: looks up the model. */
    suspend fun checkKey(apiKey: String): KeyCheck = withContext(Dispatchers.IO) {
        try {
            clientFor(apiKey).models().retrieve(MODEL)
            KeyCheck.Ok
        } catch (e: UnauthorizedException) {
            KeyCheck.Refused(e.statusCode())
        } catch (e: PermissionDeniedException) {
            KeyCheck.Refused(e.statusCode())
        } catch (e: Exception) {
            Log.w(TAG, "Key check failed", e)
            KeyCheck.Failed
        }
    }

    sealed interface KeyCheck {
        data object Ok : KeyCheck
        data class Refused(val status: Int) : KeyCheck
        data object Failed : KeyCheck
    }

    companion object {
        private const val TAG = "Tolerance.Claude"
        const val MODEL = "claude-haiku-5-5"
        // USD per 1M tokens (prompts under 100K tokens); cache reads are a tenth of input
        private const val COST_PER_M_INPUT = 0.1
        private const val COST_PER_M_CACHED = 0.01
        private const val COST_PER_M_OUTPUT = 0.5
    }
}
