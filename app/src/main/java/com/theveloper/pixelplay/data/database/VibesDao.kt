package com.theveloper.pixelplay.data.database

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import kotlinx.coroutines.flow.Flow

@Dao
interface VibesDao {

    @Query("SELECT * FROM vibes_songs ORDER BY date_added DESC")
    fun getAllSongs(): Flow<List<VibesSongEntity>>

    @Query("SELECT * FROM vibes_songs")
    suspend fun getAllSongsOnce(): List<VibesSongEntity>

    @Query("SELECT * FROM vibes_songs WHERE spotify_id = :spotifyId LIMIT 1")
    suspend fun getBySpotifyId(spotifyId: String): VibesSongEntity?

    @Query("SELECT local_song_id FROM vibes_songs WHERE local_song_id IS NOT NULL")
    fun getBackedUpLocalSongIds(): Flow<List<Long>>

    @Query("SELECT local_song_id FROM vibes_songs WHERE local_song_id IS NOT NULL")
    suspend fun getBackedUpLocalSongIdsOnce(): List<Long>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertSongs(songs: List<VibesSongEntity>)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertSong(song: VibesSongEntity)

    @Query("DELETE FROM vibes_songs WHERE spotify_id IN (:spotifyIds)")
    suspend fun deleteBySpotifyIds(spotifyIds: List<String>)

    @Query("DELETE FROM vibes_songs")
    suspend fun clearAll()
}
