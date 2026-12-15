package com.theveloper.pixelplay.data.database

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import kotlinx.coroutines.flow.Flow

@Dao
interface VibesLocalSyncCacheDao {

    @Query("SELECT * FROM vibes_local_sync_cache")
    suspend fun getAllOnce(): List<VibesLocalSyncCacheEntity>

    @Query("SELECT * FROM vibes_local_sync_cache WHERE local_song_id = :songId LIMIT 1")
    suspend fun getBySongId(songId: Long): VibesLocalSyncCacheEntity?

    @Query("SELECT * FROM vibes_local_sync_cache WHERE status = :status")
    suspend fun getByStatusOnce(status: Int): List<VibesLocalSyncCacheEntity>

    @Query("SELECT COUNT(*) FROM vibes_local_sync_cache WHERE status = :status")
    fun observeCountByStatus(status: Int): Flow<Int>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsert(entity: VibesLocalSyncCacheEntity)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun upsertAll(entities: List<VibesLocalSyncCacheEntity>)

    @Query("DELETE FROM vibes_local_sync_cache WHERE local_song_id IN (:songIds)")
    suspend fun deleteBySongIds(songIds: List<Long>)

    @Query("DELETE FROM vibes_local_sync_cache")
    suspend fun clearAll()
}
