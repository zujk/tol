package lol.tolerance.android.scoring

import lol.tolerance.android.extraction.Platform
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class ScoreResultsTest {

    private fun post(id: String) =
        ScoringSpec.Post(id = id, platform = Platform.TWITTER, text = "hello {world}", source = "@someone")

    private fun streamed(vararg chunks: String): List<String> {
        val items = mutableListOf<String>()
        val stream = ResultStream { items += it }
        chunks.forEach(stream::append)
        return items
    }

    @Test
    fun streamHandsOverEachObjectAsSoonAsItCloses() {
        val items = mutableListOf<String>()
        val stream = ResultStream { items += it }
        stream.append("{\"results\": [{\"id\": \"a\", \"score\": 7")
        assertTrue(items.isEmpty())
        stream.append(", \"reason\": \"cute dog\"}, {\"id\": \"b\",")
        assertEquals(listOf("{\"id\": \"a\", \"score\": 7, \"reason\": \"cute dog\"}"), items)
        stream.append(" \"score\": 2}]}")
        assertEquals(2, items.size)
        assertEquals("{\"id\": \"b\", \"score\": 2}", items[1])
    }

    @Test
    fun streamIgnoresBracesAndQuotesInsideStrings() {
        val items = streamed(
            "[{\"id\": \"a\", \"reason\": \"says \\\"}{\\\" and [ ] ",
            "lol\", \"narratives\": [1, 2], \"score\": 9}]",
        )
        assertEquals(1, items.size)
        val item = ScoreResults.parseItem(items[0])!!
        assertEquals("says \"}{\" and [ ] lol", item["reason"])
        assertEquals(listOf(1, 2), ScoringSpec.readNarratives(item))
    }

    @Test
    fun streamSplitsAtAnyCharacter() {
        val reply = "```json\n{\"results\": [{\"id\": \"a\", \"score\": 3}, {\"id\": \"b\", \"score\": 8, \"reason\": \"a \\\\ b\"}]}\n```"
        // One character at a time, the worst case for chunk boundaries
        val items = streamed(*reply.map { it.toString() }.toTypedArray())
        assertEquals(2, items.size)
        assertEquals(8, ScoringSpec.readScore(ScoreResults.parseItem(items[1])!!))
    }

    @Test
    fun streamSkipsALoneObject() {
        // Not in an array: left for the whole-reply fallback
        assertTrue(streamed("{\"id\": \"a\", \"score\": 5}").isEmpty())
        assertEquals(1, ScoreResults.parseItems("{\"id\": \"a\", \"score\": 5}")!!.size)
    }

    @Test
    fun resultsMatchByIdThenPositionAndDropCalibration() {
        val posts = listOf(post("a"), post("b"))
        val byId = ScoreResults.toResult(mapOf("id" to "b", "score" to 4.0), 0, posts, cost = 0.0)!!
        assertEquals("b", byId.postId)
        // Unknown id: falls back to position
        val byPosition = ScoreResults.toResult(mapOf("id" to "zzz", "score" to 6.0), 0, posts, cost = 0.0)!!
        assertEquals("a", byPosition.postId)
        assertNull(ScoreResults.toResult(mapOf("id" to "calibration-1", "score" to 2.0), 2, posts, cost = 0.0))
        // No score and no sub-ratings
        assertNull(ScoreResults.toResult(mapOf("id" to "a"), 0, posts, cost = 0.0))
    }

    @Test
    fun wholeReplyParsingStillHandlesProseAndFences() {
        val reply = "Here you go:\n```json\n{\"results\": [{\"id\": \"a\", \"score\": 3}]}\n```"
        assertEquals(1, ScoreResults.parseItems(reply)!!.size)
        assertEquals(1, ScoreResults.parseItems("Sure! {\"results\": [{\"id\": \"a\", \"score\": 3}]} Hope that helps")!!.size)
        assertNull(ScoreResults.parseItems("no json here"))
    }

    @Test
    fun claudePromptPutsTheFixedRulesInTheSystemPrompt() {
        val system = ScoringSpec.systemPrompt()
        assertTrue(system.contains("Measure CHEAP PAYOFF"))
        assertTrue(system.contains("Give an ad score 10"))
        assertFalse(ScoringSpec.systemPrompt(adNote = false).contains("Give an ad score 10"))

        val user = ScoringSpec.userPrompt(
            listOf(post("a").copy(media = ScoringSpec.Media.IMAGE)),
            listOf(ScoringSpec.Theme("crypto", "Posts about crypto")),
        )
        assertTrue(user.contains("ID: a"))
        assertTrue(user.contains("Platform: Twitter (with image)"))
        assertTrue(user.contains("The image is part of the payoff"))
        assertTrue(user.contains("1. \"crypto\": Posts about crypto"))
        assertTrue(user.contains("\"narratives\""))
        assertFalse(user.contains("Measure CHEAP PAYOFF"))
        // Nothing that changes per batch is in the cached part
        assertEquals(system, ScoringSpec.systemPrompt())
    }
}
