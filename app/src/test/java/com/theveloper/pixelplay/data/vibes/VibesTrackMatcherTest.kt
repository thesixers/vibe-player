package com.theveloper.pixelplay.data.vibes

import com.theveloper.pixelplay.data.network.vibes.VibesAlbumDto
import com.theveloper.pixelplay.data.network.vibes.VibesArtistDto
import com.theveloper.pixelplay.data.network.vibes.VibesTrackDto
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class VibesTrackMatcherTest {

    private fun serverTrack(
        spotifyId: String = "sp_1",
        name: String = "Akonuche",
        artists: List<String> = listOf("Priesst"),
        durationMs: Long = 168_000L
    ) = VibesTrackDto(
        id = 1L,
        spotifyId = spotifyId,
        name = name,
        durationMs = durationMs,
        artists = artists.mapIndexed { idx, a -> VibesArtistDto(id = idx + 1L, name = a) },
        album = VibesAlbumDto(id = 10L, name = name)
    )

    @Test
    fun cleanTitleAndQueries_stripsBlogNoiseAndUnknownArtist() {
        val queries = VibesTrackMatcher.buildSearchQueries(
            rawTitle = "Akonuche (Official Video) | Xclusiveloaded",
            rawArtist = "Unknown Artist",
            filePath = "/storage/emulated/0/Music/Akonuche_Xclusiveloaded.mp3"
        )

        assertTrue(queries.none { it.contains("Unknown Artist", ignoreCase = true) })
        assertTrue(queries.none { it.contains("Xclusiveloaded", ignoreCase = true) })
        assertEquals("Akonuche", queries.first())
    }

    @Test
    fun verifyMatch_acceptsValidCleanOrDirtyBlogTrackWithinDuration() {
        val candidate = serverTrack(
            name = "Akonuche",
            artists = listOf("Priesst"),
            durationMs = 168_000L
        )

        assertTrue(
            VibesTrackMatcher.verifyMatch(
                localTitle = "Akonuche | Xclusiveloaded",
                localArtist = "Priesst",
                localDurationMs = 170_500L,
                filePath = "/Music/Akonuche | Xclusiveloaded.mp3",
                serverTrack = candidate
            )
        )
    }

    @Test
    fun verifyMatch_rejectsDurationMismatchVoiceNoteOrSkit() {
        val candidate = serverTrack(
            name = "Intro",
            artists = listOf("Phyno"),
            durationMs = 210_000L
        )

        assertFalse(
            VibesTrackMatcher.verifyMatch(
                localTitle = "Intro",
                localArtist = "Phyno",
                localDurationMs = 18_000L,
                filePath = "/Music/Intro.mp3",
                serverTrack = candidate
            )
        )
    }

    @Test
    fun verifyMatch_rejectsEmptyOrSymbolOnlyMetadata() {
        val candidate = serverTrack(name = "Grace", artists = listOf("Burna Boy"), durationMs = 200_000L)

        assertFalse(
            VibesTrackMatcher.verifyMatch(
                localTitle = "| Xclusiveloaded",
                localArtist = "...",
                localDurationMs = 200_000L,
                filePath = "/Music/recording.mp3",
                serverTrack = candidate
            )
        )
    }

    @Test
    fun verifyMatch_matchesArtistDashTitleWithUnknownArtistWhenDurationMatches() {
        val candidate = serverTrack(
            spotifyId = "sp_ll",
            name = "Last Last",
            artists = listOf("Burna Boy"),
            durationMs = 172_000L
        )

        assertTrue(
            VibesTrackMatcher.verifyMatch(
                localTitle = "Burna Boy - Last Last [TrendyBeatz.com]",
                localArtist = "Unknown Artist",
                localDurationMs = 172_500L,
                filePath = "/Music/Burna Boy - Last Last.mp3",
                serverTrack = candidate
            )
        )
    }
}
