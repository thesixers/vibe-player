package com.theveloper.pixelplay.data.database

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

@Entity(
    tableName = "vibes_songs",
    indices = [
        Index(value = ["local_song_id"], unique = false)
    ]
)
data class VibesSongEntity(
    @PrimaryKey
    @ColumnInfo(name = "spotify_id")
    val spotifyId: String,
    @ColumnInfo(name = "title")
    val title: String,
    @ColumnInfo(name = "artist")
    val artist: String,
    @ColumnInfo(name = "album")
    val album: String,
    @ColumnInfo(name = "duration_ms")
    val durationMs: Long,
    @ColumnInfo(name = "track_number")
    val trackNumber: Int = 0,
    @ColumnInfo(name = "disc_number")
    val discNumber: Int? = null,
    @ColumnInfo(name = "year")
    val year: Int = 0,
    @ColumnInfo(name = "genre")
    val genre: String? = null,
    @ColumnInfo(name = "artwork_url")
    val artworkUrl: String? = null,
    @ColumnInfo(name = "local_song_id")
    val localSongId: Long? = null,
    @ColumnInfo(name = "date_added")
    val dateAdded: Long = System.currentTimeMillis()
)
