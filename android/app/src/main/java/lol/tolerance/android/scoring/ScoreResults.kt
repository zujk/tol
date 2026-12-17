package lol.tolerance.android.scoring

import com.squareup.moshi.Moshi

/** Post id -> result from one scoring call, shared by [OpenRouterClient] and [ClaudeClient]. */
data class ScoreResult(
    val postId: String,
    val score: Int,   // 1-10
    val reason: String,
    val dims: ScoringSpec.Dims?,
    val narratives: List<Int>, // 1-based indexes into the themes sent
    val cost: Double,
)

/**
 * Reading the model's reply. Pure Kotlin (no Android types) so it can be unit tested.
 */
object ScoreResults {

    private val any = Moshi.Builder().build().adapter(Any::class.java).lenient()

    /** The result items from a whole reply: {"results": [...]}, a bare array, or a single object. */
    @Suppress("UNCHECKED_CAST")
    fun parseItems(reply: String): List<Any>? {
        val content = Regex("```(?:json)?\\s*([\\s\\S]*?)```").find(reply)?.groupValues?.get(1)?.trim() ?: reply
        // Lenient parsing reads leading prose ("Sure! {...}") as a bare string: only a list or
        // object counts, else look for the JSON object inside
        val parsed = parseJson(content)?.takeIf { it is List<*> || it is Map<*, *> }
            ?: Regex("\\{[\\s\\S]*\\}").find(content)?.let { m -> parseJson(m.value) }
        return when (parsed) {
            is List<*> -> parsed as List<Any>
            is Map<*, *> -> (parsed["results"] ?: parsed["data"]) as? List<Any>
                ?: if (parsed.containsKey("score")) listOf(parsed) else null
            else -> null
        }
    }

    /** One result object, as [ResultStream] hands it over. */
    fun parseItem(json: String): Map<*, *>? = parseJson(json) as? Map<*, *>

    private fun parseJson(json: String): Any? = try { any.fromJson(json) } catch (_: Exception) { null }

    /**
     * The result for the [index]th item of a reply to [posts], or null for a calibration post
     * or an item without a usable score. Items are matched by id, else by position: the
     * calibration posts are appended after the real ones.
     */
    fun toResult(item: Any?, index: Int, posts: List<ScoringSpec.Post>, cost: Double): ScoreResult? {
        val map = item as? Map<*, *> ?: return null
        val itemId = (map["id"] ?: map["postId"] ?: map["post_id"])?.toString()?.trim()
        if (ScoringSpec.isCalibrationId(itemId)) return null
        val postId = itemId?.takeIf { id -> posts.any { it.id == id } } ?: posts.getOrNull(index)?.id ?: return null
        val score = ScoringSpec.readScore(map) ?: return null
        return ScoreResult(
            postId = postId,
            score = score,
            reason = (map["reason"] as? String).orEmpty(),
            dims = ScoringSpec.parseDims(map),
            narratives = ScoringSpec.readNarratives(map),
            cost = cost,
        )
    }
}

/**
 * Picks complete result objects out of a JSON reply while it is still streaming in, so each
 * post's score can be used as soon as the model has written it rather than when the whole
 * batch is done.
 *
 * Feed text with [append]; [onItem] gets the raw JSON of every object that sits directly in an
 * array (`{"results": [{...}, {...}]}` or a bare `[{...}]`), once it closes. Strings and escapes
 * are tracked, so braces inside a reason don't confuse it. Anything that isn't one of those
 * items (a code fence, prose, a lone object) is skipped: read the whole reply with
 * [ScoreResults.parseItems] when nothing came out.
 */
class ResultStream(private val onItem: (String) -> Unit) {
    private val text = StringBuilder()
    private val open = StringBuilder() // stack of '{' and '['
    private var pos = 0
    private var inString = false
    private var escaped = false
    private var itemStart = -1
    private var itemDepth = -1

    var items = 0
        private set

    fun append(chunk: String) {
        text.append(chunk)
        while (pos < text.length) {
            step(text[pos])
            pos++
        }
    }

    private fun step(c: Char) {
        if (inString) {
            when {
                escaped -> escaped = false
                c == '\\' -> escaped = true
                c == '"' -> inString = false
            }
            return
        }
        when (c) {
            '"' -> inString = true
            '{' -> {
                if (itemStart < 0 && open.lastOrNull() == '[') {
                    itemStart = pos
                    itemDepth = open.length
                }
                open.append(c)
            }
            '[' -> open.append(c)
            '}', ']' -> {
                if (open.isNotEmpty()) open.setLength(open.length - 1)
                if (c == '}' && itemStart >= 0 && open.length == itemDepth) {
                    items++
                    onItem(text.substring(itemStart, pos + 1))
                    itemStart = -1
                }
            }
        }
    }
}
