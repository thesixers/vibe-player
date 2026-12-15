package com.theveloper.pixelplay.data.vibes

import com.theveloper.pixelplay.data.network.vibes.VibesTrackDto
import java.io.File
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min

/**
 * Port of vibes-desktop's local-to-Spotify track matching pipeline with hardened
 * guards against empty-string score inflation, missing artist tags, redundant queries,
 * and duration mismatches.
 */
object VibesTrackMatcher {

    const val MATCH_THRESHOLD = 0.75
    const val UNKNOWN_ARTIST_TITLE_THRESHOLD = 0.85
    const val MAX_DURATION_DIFF_MS = 10_000L
    const val STRICT_DURATION_DIFF_MS = 8_000L

    private val unknownArtistLabels = setOf(
        "unknown artist",
        "<unknown>",
        "unknown",
        "various artists",
        "various",
        "va"
    )

    private val junkTokens = setOf(
        "ft.", "feat.", "feat", "ft", "featuring",
        "prod.", "prod", "via:", "via", "-", "&", "x",
        "9jaflaver.com", "9jaflaver",
        "tooxclusive.com", "tooxclusive",
        "xclusiveloaded.com", "xclusiveloaded",
        "trendybeatz.com", "trendybeatz",
        "naijaloaded.com", "naijaloaded",
        "justnaija.com", "justnaija",
        "val9ja.com", "val9ja",
        "krizbeatz"
    )

    private val audioExtRegex = Regex("""\.(mp3|m4a|flac|wav|ogg|aac|opus|wma|aiff)$""", RegexOption.IGNORE_CASE)
    private val trailingWordExtRegex = Regex("""\.[a-zA-Z0-9]{2,5}$""")
    private val squareBracketNoiseRegex = Regex("""\[[^\]]*]""")
    private val parenNoiseRegex = Regex(
        """\(\s*(?:official\s*(?:music\s*)?(?:video|audio|visualizer|lyric\s*video)?|lyrics?|audio|visualizer|hd|hq|explicit|clean|feat\.?\b[^)]*|ft\.?\b[^)]*|featuring\b[^)]*|prod\.?\b[^)]*)\s*\)""",
        RegexOption.IGNORE_CASE
    )
    private val nonAlnumRegex = Regex("""[^a-z0-9\s]+""")
    private val multiSpaceRegex = Regex("""\s+""")

    fun cleanTitleForSearch(rawTitle: String?, fileName: String = ""): String {
        val rawTrimmed = rawTitle?.trim().orEmpty()
        var candidate = if (rawTrimmed.isBlank() || rawTrimmed.equals("<unknown>", ignoreCase = true)) {
            stripExtensionAndSeparators(fileName)
        } else {
            rawTrimmed
        }

        if (candidate.contains('|')) {
            val beforePipe = candidate.substringBefore('|').trim()
            candidate = if (beforePipe.isNotBlank()) {
                beforePipe
            } else {
                candidate.replace("|", " ")
            }
        }

        candidate = squareBracketNoiseRegex.replace(candidate, " ")
        candidate = parenNoiseRegex.replace(candidate, " ")
        candidate = candidate.replace("(", " ").replace(")", " ")
        candidate = candidate.replace(",", " ").replace(":", " ")

        val words = multiSpaceRegex.split(candidate.trim()).filter { it.isNotEmpty() }
        val cleaned = ArrayList<String>(words.size)
        for (index in words.indices) {
            val word = words[index]
            val lower = word.lowercase()
            if (lower in junkTokens) continue
            if (index == words.lastIndex && trailingWordExtRegex.matches(word)) continue
            if (index == words.lastIndex && word.startsWith("@")) continue
            if (word.startsWith("%")) continue
            cleaned += word
        }

        return cleaned.joinToString(" ").trim()
    }

    fun cleanArtistForSearch(rawArtist: String?): String {
        val trimmed = rawArtist?.trim().orEmpty()
        if (trimmed.isBlank() || trimmed.lowercase() in unknownArtistLabels) {
            return ""
        }
        return cleanTitleForSearch(trimmed.replace(',', ' ').replace(';', ' '))
    }

    fun cleanFileNameForSearch(filePath: String): String {
        val name = filePath.takeIf { it.isNotBlank() }?.let { File(it).name }.orEmpty()
        if (name.isBlank()) return ""
        return cleanTitleForSearch("", name)
    }

    fun buildSearchQueries(rawTitle: String?, rawArtist: String?, filePath: String): List<String> {
        val cleanTitle = cleanTitleForSearch(rawTitle, filePath.takeIf { it.isNotBlank() }?.let { File(it).name }.orEmpty())
        val cleanArtist = cleanArtistForSearch(rawArtist)
        val cleanFile = cleanFileNameForSearch(filePath)

        val queries = LinkedHashSet<String>(3)
        if (cleanTitle.isNotBlank() && cleanArtist.isNotBlank()) {
            queries += "$cleanTitle $cleanArtist"
        }
        if (cleanTitle.isNotBlank()) {
            queries += cleanTitle
        }
        if (cleanFile.length >= 2 && cleanFile != cleanTitle && cleanFile != "$cleanTitle $cleanArtist") {
            queries += cleanFile
        }
        return queries.toList()
    }

    fun verifyMatch(
        localTitle: String?,
        localArtist: String?,
        localDurationMs: Long,
        filePath: String,
        serverTrack: VibesTrackDto
    ): Boolean {
        if (serverTrack.spotifyId.isBlank() || serverTrack.name.isBlank()) return false

        // Reject clear duration mismatches (prevents voice notes / skits / wrong edits)
        if (localDurationMs > 0L && serverTrack.durationMs > 0L) {
            if (abs(localDurationMs - serverTrack.durationMs) > MAX_DURATION_DIFF_MS) {
                return false
            }
        }

        val fileName = filePath.takeIf { it.isNotBlank() }?.let { File(it).name }.orEmpty()
        val serverTitle = normalizeForComparison(cleanTitleForSearch(serverTrack.name))
        if (serverTitle.isEmpty()) return false

        val serverArtist = normalizeForComparison(
            serverTrack.artists.orEmpty().joinToString(" ") { cleanArtistForSearch(it.name) }
        )

        val primaryTitle = normalizeForComparison(cleanTitleForSearch(localTitle, fileName))
        val cleanedArtist = normalizeForComparison(cleanArtistForSearch(localArtist))

        if (primaryTitle.isNotEmpty() && scoreCandidate(
                localTitleNorm = primaryTitle,
                localArtistNorm = cleanedArtist,
                localDurationMs = localDurationMs,
                serverTitleNorm = serverTitle,
                serverArtistNorm = serverArtist,
                serverDurationMs = serverTrack.durationMs
            )
        ) {
            return true
        }

        // Fallback when ID3 title was generic ("Track 01") but filename carries title & artist
        val fileCleanNorm = normalizeForComparison(cleanFileNameForSearch(filePath))
        if (fileCleanNorm.isNotEmpty() && fileCleanNorm != primaryTitle) {
            val serverCombined = normalizeForComparison("$serverTitle $serverArtist")
            val containsTitle = fileCleanNorm.contains(serverTitle) || serverTitle.contains(fileCleanNorm)
            val sim = compareTwoStrings(fileCleanNorm, serverCombined)
            val durationOk = localDurationMs <= 0L || serverTrack.durationMs <= 0L ||
                abs(localDurationMs - serverTrack.durationMs) <= STRICT_DURATION_DIFF_MS
            if (containsTitle && sim >= 0.7 && durationOk) {
                return true
            }
        }

        return false
    }

    private fun scoreCandidate(
        localTitleNorm: String,
        localArtistNorm: String,
        localDurationMs: Long,
        serverTitleNorm: String,
        serverArtistNorm: String,
        serverDurationMs: Long
    ): Boolean {
        if (localTitleNorm.isEmpty() || serverTitleNorm.isEmpty()) return false

        // When the local file has no usable artist tag ("Unknown Artist"), lean on high title match + duration
        // or check if the title/filename embeds both the server title and artist ("Artist - Title").
        if (localArtistNorm.isEmpty() || serverArtistNorm.isEmpty()) {
            val durationVerified = localDurationMs > 0L && serverDurationMs > 0L &&
                abs(localDurationMs - serverDurationMs) <= STRICT_DURATION_DIFF_MS
            if (!durationVerified) return false

            val titleSim = if (localTitleNorm == serverTitleNorm) {
                1.0
            } else {
                compareTwoStrings(localTitleNorm, serverTitleNorm)
            }
            if (titleSim >= UNKNOWN_ARTIST_TITLE_THRESHOLD) return true

            if (localArtistNorm.isEmpty() && serverArtistNorm.isNotEmpty()) {
                val embedsBoth = localTitleNorm.contains(serverTitleNorm) &&
                    multiSpaceRegex.split(serverArtistNorm).any { token ->
                        token.length >= 2 && localTitleNorm.contains(token)
                    }
                if (embedsBoth) return true
            }
            return false
        }

        var totalScore = 0.0

        // 1. Title similarity (weight 0.6), guarding short substring accidental hits
        val titleLenRatio = min(localTitleNorm.length, serverTitleNorm.length).toDouble() /
            max(localTitleNorm.length, serverTitleNorm.length).toDouble()
        totalScore += if (localTitleNorm == serverTitleNorm ||
            ((serverTitleNorm.contains(localTitleNorm) || localTitleNorm.contains(serverTitleNorm)) && titleLenRatio >= 0.45)
        ) {
            0.6
        } else {
            compareTwoStrings(localTitleNorm, serverTitleNorm) * 0.6
        }

        // 2. Artist similarity (weight 0.4)
        totalScore += if (serverArtistNorm.contains(localArtistNorm) || localArtistNorm.contains(serverArtistNorm)) {
            0.4
        } else {
            compareTwoStrings(localArtistNorm, serverArtistNorm) * 0.4
        }

        // 3. Bonus: every word of local artist appears in server artist (+0.1)
        val localArtistTokens = multiSpaceRegex.split(localArtistNorm).filter { it.length >= 2 }
        if (localArtistTokens.isNotEmpty() && localArtistTokens.all { token -> serverArtistNorm.contains(token) }) {
            totalScore += 0.1
        }

        // 4. Bonus: artist mentioned in server title (+0.1)
        if (serverTitleNorm.contains(localArtistNorm) || localArtistNorm.contains(serverTitleNorm)) {
            totalScore += 0.1
        }

        // 5. Bonus: title appears in server artist (+0.1)
        if (serverArtistNorm.contains(localTitleNorm) || localTitleNorm.contains(serverArtistNorm)) {
            totalScore += 0.1
        }

        return totalScore >= MATCH_THRESHOLD
    }

    /**
     * Exact bigram Dice coefficient matching JS `string-similarity.compareTwoStrings`.
     */
    fun compareTwoStrings(first: String, second: String): Double {
        val a = first.replace(" ", "")
        val b = second.replace(" ", "")
        if (a.isEmpty() || b.isEmpty()) return 0.0
        if (a == b) return 1.0
        if (a.length == 1 && b.length == 1) return 0.0
        if (a.length < 2 || b.length < 2) return 0.0

        val firstBigrams = HashMap<String, Int>(a.length)
        for (i in 0 until a.length - 1) {
            val bigram = a.substring(i, i + 2)
            firstBigrams[bigram] = (firstBigrams[bigram] ?: 0) + 1
        }

        var intersectionSize = 0
        for (i in 0 until b.length - 1) {
            val bigram = b.substring(i, i + 2)
            val count = firstBigrams[bigram] ?: 0
            if (count > 0) {
                firstBigrams[bigram] = count - 1
                intersectionSize++
            }
        }

        return (2.0 * intersectionSize) / (a.length + b.length - 2)
    }

    fun normalizeForComparison(raw: String?): String {
        if (raw.isNullOrBlank()) return ""
        return nonAlnumRegex.replace(raw.lowercase(), " ")
            .replace(multiSpaceRegex, " ")
            .trim()
    }

    private fun stripExtensionAndSeparators(fileName: String): String {
        if (fileName.isBlank()) return ""
        return audioExtRegex.replace(fileName, "")
            .replace("%20", " ")
            .replace("_", " ")
            .replace("-", " ")
    }
}
