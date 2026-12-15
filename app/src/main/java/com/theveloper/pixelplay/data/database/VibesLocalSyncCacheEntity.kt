package com.theveloper.pixelplay.data.database

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

@Entity(
    tableName = "vibes_local_sync_cache",
    indices = [
        Index(value = ["file_path"], unique = false),
        Index(value = ["spotify_id"], unique = false),
        Index(value = ["status"], unique = false)
    ]
)
data class VibesLocalSyncCacheEntity(
    @PrimaryKey
    @ColumnInfo(name = "local_song_id")
    val localSongId: Long,
    @ColumnInfo(name = "file_path")
    val filePath: String,
    @ColumnInfo(name = "date_modified")
    val dateModified: Long,
    @ColumnInfo(name = "status")
    val status: Int,
    @ColumnInfo(name = "spotify_id")
    val spotifyId: String? = null,
    @ColumnInfo(name = "title")
    val title: String? = null,
    @ColumnInfo(name = "artist")
    val artist: String? = null,
    @ColumnInfo(name = "album")
    val album: String? = null,
    @ColumnInfo(name = "album_artist")
    val albumArtist: String? = null,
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
    @ColumnInfo(name = "cached_track_json")
    val cachedTrackJson: String? = null,
    @ColumnInfo(name = "updated_at")
    val updatedAt: Long = System.currentTimeMillis()
)
