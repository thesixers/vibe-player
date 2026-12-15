package com.theveloper.pixelplay.data.vibes

import android.content.ContentUris
import android.content.ContentValues
import android.content.Context
import android.graphics.BitmapFactory
import android.media.MediaScannerConnection
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.os.ParcelFileDescriptor
import android.provider.MediaStore
import androidx.core.net.toUri
import androidx.work.WorkManager
import com.google.gson.Gson
import com.kyant.taglib.Picture
import com.kyant.taglib.TagLib
import com.theveloper.pixelplay.data.database.AlbumEntity
import com.theveloper.pixelplay.data.database.ArtistEntity
import com.theveloper.pixelplay.data.database.FavoritesDao
import com.theveloper.pixelplay.data.database.FavoritesEntity
import com.theveloper.pixelplay.data.database.LocalPlaylistDao
import com.theveloper.pixelplay.data.database.MusicDao
import com.theveloper.pixelplay.data.database.SongArtistCrossRef
import com.theveloper.pixelplay.data.database.SongEntity
import com.theveloper.pixelplay.data.database.SongSummary
import com.theveloper.pixelplay.data.database.SourceType
import com.theveloper.pixelplay.data.database.VibesDao
import com.theveloper.pixelplay.data.database.VibesLocalSyncCacheDao
import com.theveloper.pixelplay.data.database.VibesLocalSyncCacheEntity
import com.theveloper.pixelplay.data.database.VibesResolutionStatus
import com.theveloper.pixelplay.data.database.VibesSongEntity
import com.theveloper.pixelplay.data.database.serializeArtistRefs
import com.theveloper.pixelplay.data.database.toSong
import com.theveloper.pixelplay.data.model.ArtistRef
import com.theveloper.pixelplay.data.model.Song
import com.theveloper.pixelplay.data.network.vibes.VibesApiService
import com.theveloper.pixelplay.data.network.vibes.VibesArtistDto
import com.theveloper.pixelplay.data.network.vibes.VibesTrackDto
import com.theveloper.pixelplay.data.preferences.UserPreferencesRepository
import com.theveloper.pixelplay.data.worker.SyncWorker
import com.theveloper.pixelplay.utils.LocalArtworkUri
import dagger.hilt.android.qualifiers.ApplicationContext
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.RandomAccessFile
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import javax.inject.Singleton
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.asRequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import org.jaudiotagger.audio.AudioFileIO
import org.jaudiotagger.tag.FieldKey
import org.jaudiotagger.tag.images.AndroidArtwork
import timber.log.Timber

data class VibesSyncState(
    val isSyncing: Boolean = false,
    val isBackingUp: Boolean = false,
    val statusMessage: String? = null,
    val processedCount: Int = 0,
    val totalCount: Int = 0,
    val lastError: String? = null
)

enum class VibesBackupOutcome {
    Uploaded,
    AlreadyBackedUp
}

data class VibesBackupSummary(
    val uploadedCount: Int,
    val alreadyBackedUpCount: Int,
    val failedCount: Int
)

@Singleton
class VibesRepository @Inject constructor(
    @ApplicationContext private val context: Context,
    private val apiService: VibesApiService,
    private val vibesDao: VibesDao,
    private val vibesLocalSyncCacheDao: VibesLocalSyncCacheDao,
    private val musicDao: MusicDao,
    private val favoritesDao: FavoritesDao,
    private val localPlaylistDao: LocalPlaylistDao,
    private val userPreferencesRepository: UserPreferencesRepository,
    private val gson: Gson,
    okHttpClient: OkHttpClient
) {

    companion object {
        const val DEFAULT_BASE_URL = "https://vibesapi.hkai.site"
        private const val PAGE_LIMIT = 50
        private const val RESOLVE_CONCURRENCY = 3
        private const val RESOLVE_BATCH_SIZE = 20
        private const val VIBES_TRACK_ID_OFFSET = 1_000_000L
        private const val VIBES_ALBUM_ID_OFFSET = 100_000_000L
        private const val VIBES_ARTIST_ID_OFFSET = 200_000_000L
        private const val DOWNLOAD_SUBFOLDER = "Vibes"
        private const val DURATION_MATCH_TOLERANCE_MS = 8_000L
    }

    private val transferClient: OkHttpClient = okHttpClient.newBuilder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(120, TimeUnit.SECONDS)
        .writeTimeout(120, TimeUnit.SECONDS)
        .callTimeout(180, TimeUnit.SECONDS)
        .build()

    private val _syncState = MutableStateFlow(VibesSyncState())
    val syncState: StateFlow<VibesSyncState> = _syncState.asStateFlow()

    private val _downloadingSpotifyIds = MutableStateFlow<Set<String>>(emptySet())
    val downloadingSpotifyIds: StateFlow<Set<String>> = _downloadingSpotifyIds.asStateFlow()

    private val _backingUpLocalSongIds = MutableStateFlow<Set<Long>>(emptySet())
    val backingUpLocalSongIds: StateFlow<Set<Long>> = _backingUpLocalSongIds.asStateFlow()

    val syncedSongCount: Flow<Int> = vibesDao.getAllSongs().map { it.size }

    val backedUpLocalSongIds: Flow<Set<Long>> =
        vibesDao.getBackedUpLocalSongIds().map { it.toSet() }

    val unresolvedLocalSongCount: Flow<Int> =
        vibesLocalSyncCacheDao.observeCountByStatus(VibesResolutionStatus.UNRESOLVED)

    suspend fun removeCachedLocalResolutions(deletedSongIds: List<Long>) {
        if (deletedSongIds.isEmpty()) return
        vibesLocalSyncCacheDao.deleteBySongIds(deletedSongIds)
    }

    /**
     * Applies cached Spotify/Vibes resolution metadata onto newly scanned MediaStore songs
     * so FULL / REBUILD rescans keep clean metadata and UNRESOLVED states offline.
     */
    suspend fun applyCachedLocalResolutions(scannedSongs: List<SongEntity>): List<SongEntity> {
        if (scannedSongs.isEmpty()) return scannedSongs
        val allCache = vibesLocalSyncCacheDao.getAllOnce()
        val cacheById = allCache.associateBy { it.localSongId }
        val cacheByPath = allCache.filter { it.filePath.isNotBlank() }.associateBy { it.filePath }
        val vibesByLocalId = vibesDao.getAllSongsOnce()
            .filter { it.localSongId != null }
            .associateBy { it.localSongId!! }

        return scannedSongs.map { song ->
            if (song.sourceType != SourceType.LOCAL) {
                return@map song.copy(vibesResolutionStatus = VibesResolutionStatus.RESOLVED)
            }

            val cached = cacheById[song.id] ?: cacheByPath[song.filePath]
            if (cached != null && cached.dateModified == song.dateAdded) {
                if (cached.status == VibesResolutionStatus.RESOLVED && !cached.title.isNullOrBlank()) {
                    return@map song.copy(
                        title = cached.title,
                        artistName = cached.artist?.takeIf { it.isNotBlank() } ?: song.artistName,
                        albumName = cached.album?.takeIf { it.isNotBlank() } ?: song.albumName,
                        albumArtist = cached.albumArtist?.takeIf { it.isNotBlank() } ?: song.albumArtist,
                        trackNumber = cached.trackNumber.takeIf { it > 0 } ?: song.trackNumber,
                        discNumber = cached.discNumber?.takeIf { it > 0 } ?: song.discNumber,
                        year = cached.year.takeIf { it > 0 } ?: song.year,
                        genre = cached.genre?.takeIf { it.isNotBlank() } ?: song.genre,
                        albumArtUriString = resolveCachedLocalArtwork(song, cached.artworkUrl),
                        vibesResolutionStatus = VibesResolutionStatus.RESOLVED
                    )
                }
                return@map song.copy(vibesResolutionStatus = cached.status)
            }

            val backedUp = vibesByLocalId[song.id]
            if (backedUp != null) {
                val primaryArtist = backedUp.artist.split(',').firstOrNull()?.trim().orEmpty()
                return@map song.copy(
                    title = backedUp.title.ifBlank { song.title },
                    artistName = backedUp.artist.ifBlank { song.artistName },
                    albumName = backedUp.album.ifBlank { song.albumName },
                    albumArtist = primaryArtist.ifBlank { song.albumArtist },
                    trackNumber = backedUp.trackNumber.takeIf { it > 0 } ?: song.trackNumber,
                    discNumber = backedUp.discNumber?.takeIf { it > 0 } ?: song.discNumber,
                    year = backedUp.year.takeIf { it > 0 } ?: song.year,
                    genre = backedUp.genre?.takeIf { it.isNotBlank() } ?: song.genre,
                    albumArtUriString = resolveCachedLocalArtwork(song, backedUp.artworkUrl),
                    vibesResolutionStatus = VibesResolutionStatus.RESOLVED
                )
            }

            song.copy(vibesResolutionStatus = VibesResolutionStatus.PENDING)
        }
    }

    suspend fun getNormalizedBaseUrl(): String {
        val raw = userPreferencesRepository.vibesServerUrlFlow.first().trim()
        val effective = raw.ifBlank { DEFAULT_BASE_URL }
        val withScheme = if (effective.startsWith("http://") || effective.startsWith("https://")) {
            effective
        } else {
            "https://$effective"
        }
        return withScheme.trimEnd('/')
    }

    suspend fun getStreamUrl(spotifyId: String): String =
        "${getNormalizedBaseUrl()}/api/tracks/stream/${Uri.encode(spotifyId)}"

    suspend fun getDownloadUrl(spotifyId: String): String =
        "${getNormalizedBaseUrl()}/api/tracks/download/${Uri.encode(spotifyId)}"

    suspend fun syncLibrary(): Result<Int> = withContext(Dispatchers.IO) {
        if (_syncState.value.isSyncing) {
            return@withContext Result.success(vibesDao.getAllSongsOnce().size)
        }

        _syncState.update {
            it.copy(
                isSyncing = true,
                statusMessage = "Connecting to Vibes...",
                processedCount = 0,
                totalCount = 0,
                lastError = null
            )
        }

        try {
            val baseUrl = getNormalizedBaseUrl()
            val allTracks = mutableListOf<VibesTrackDto>()
            var page = 1
            var totalPages = 1

            do {
                val response = apiService.getTracks(
                    url = "$baseUrl/api/tracks/tracks",
                    page = page,
                    limit = PAGE_LIMIT
                )
                allTracks += response.data
                totalPages = response.metadata.totalPages.coerceAtLeast(1)
                _syncState.update {
                    it.copy(
                        statusMessage = "Fetched ${allTracks.size} of ${response.metadata.totalCount} tracks",
                        processedCount = allTracks.size,
                        totalCount = response.metadata.totalCount
                    )
                }
                page++
            } while (page <= totalPages)

            val tracksMissingAlbum = allTracks.filter { it.album == null || it.album.name.isBlank() }
            val fallbackAlbums = if (tracksMissingAlbum.isNotEmpty()) {
                fetchAlbumLookup(baseUrl, tracksMissingAlbum)
            } else {
                FallbackAlbumLookup(emptyMap(), emptyMap())
            }

            // Resolve pending / newly added / modified local songs via Vibes + Spotify
            // before reconciling cloud tracks so albums & deduplication line up cleanly.
            resolvePendingLocalSongs(
                baseUrl = baseUrl,
                cloudTracks = allTracks,
                cloudFallbackAlbums = fallbackAlbums,
                updateSyncProgress = true
            )

            val existingLocalMatches = vibesDao.getAllSongsOnce().associateBy { it.spotifyId }
            val resolvedCacheBySpotifyId = vibesLocalSyncCacheDao.getAllOnce()
                .filter { it.status == VibesResolutionStatus.RESOLVED && !it.spotifyId.isNullOrBlank() }
                .groupBy { it.spotifyId!! }
            val allExistingSongs = musicDao.getAllSongsList()
            val allExistingCrossRefs = musicDao.getAllSongArtistCrossRefsList()
            val localSongs = allExistingSongs.filter { it.sourceType == SourceType.LOCAL }
            val localSongIds = localSongs.mapTo(HashSet()) { it.id }
            val localSummaries = localSongs.map {
                SongSummary(
                    id = it.id,
                    title = it.title,
                    artistName = it.artistName,
                    albumName = it.albumName,
                    duration = it.duration
                )
            }
            val localById = localSummaries.associateBy { it.id }
            val localAlbumSongCounts = localSongs.groupingBy { it.albumId }.eachCount()
            val localArtistSongIdsByArtist = allExistingCrossRefs
                .asSequence()
                .filter { it.songId in localSongIds }
                .groupBy(keySelector = { it.artistId }, valueTransform = { it.songId })

            val existingArtistsRaw = musicDao.getAllArtistsListRaw()
            val existingArtistByName = existingArtistsRaw.associateBy { it.name.trim().lowercase() }
            val existingLocalAlbums = musicDao.getAllAlbumsList(emptyList(), false, 0)
                .filter { it.id > 0L && it.id in localAlbumSongCounts }
            val existingAlbumByKey = LinkedHashMap<String, AlbumEntity>().apply {
                existingLocalAlbums.forEach { album ->
                    putIfAbsent(albumLookupKey(album.title, album.artistName), album)
                    album.albumArtist?.takeIf { it.isNotBlank() }?.let { albArt ->
                        putIfAbsent(albumLookupKey(album.title, albArt), album)
                    }
                }
            }

            val now = System.currentTimeMillis()
            val vibesEntities = mutableListOf<VibesSongEntity>()
            val unifiedSongs = mutableListOf<SongEntity>()
            val albumBuilders = linkedMapOf<Long, MutableAlbumAccumulator>()
            val artistBuilders = linkedMapOf<Long, MutableArtistAccumulator>()
            val crossRefs = mutableListOf<SongArtistCrossRef>()
            val existingCloudSongIds = existingSongsByIdSet(allExistingSongs)

            allTracks.distinctBy { it.spotifyId }.forEach { track ->
                if (track.spotifyId.isBlank()) return@forEach

                val artistsList = track.artists.orEmpty()
                val primaryArtistName = artistsList.firstOrNull()?.name?.ifBlank { null } ?: "Unknown Artist"
                val combinedArtistName = artistsList
                    .map { it.name.trim() }
                    .filter { it.isNotEmpty() }
                    .joinToString(", ")
                    .ifBlank { primaryArtistName }

                val albumMeta = resolveTrackAlbumMeta(track, fallbackAlbums)
                val albumTitle = albumMeta?.albumName?.ifBlank { null } ?: "Vibes Singles"
                val albumYear = parseYear(albumMeta?.releaseDate ?: track.releaseDate)
                val artworkUrl = albumMeta?.artworkUrl?.takeIf { it.isNotBlank() }
                    ?: track.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
                    ?: artistsList.firstOrNull()?.images?.firstOrNull()?.url

                val genre = artistsList.firstOrNull()?.genres?.firstOrNull()
                val existing = existingLocalMatches[track.spotifyId]

                val matchedLocalId = existing?.localSongId?.takeIf { it in localById }
                    ?: resolvedCacheBySpotifyId[track.spotifyId]?.firstOrNull { it.localSongId in localById }?.localSongId
                    ?: findMatchingLocalSongId(
                        trackTitle = track.name,
                        primaryArtistName = primaryArtistName,
                        combinedArtistName = combinedArtistName,
                        durationMs = track.durationMs,
                        localSummaries = localSummaries
                    )

                vibesEntities += VibesSongEntity(
                    spotifyId = track.spotifyId,
                    title = track.name,
                    artist = combinedArtistName,
                    album = albumTitle,
                    durationMs = track.durationMs,
                    trackNumber = track.trackNumber,
                    discNumber = track.discNumber,
                    year = albumYear,
                    genre = genre,
                    artworkUrl = artworkUrl,
                    localSongId = matchedLocalId,
                    dateAdded = existing?.dateAdded ?: now
                )

                val songId = syntheticTrackId(track.spotifyId)

                // Deduplicate: if this track already exists locally (downloaded or uploaded),
                // preserve any cloud favorite/playlist entries on the local ID and omit the cloud row.
                if (matchedLocalId != null) {
                    if (songId in existingCloudSongIds) {
                        migrateCloudUserStateToLocal(songId, matchedLocalId)
                    }
                    return@forEach
                }

                val existingAlbumMatch = existingAlbumByKey[albumLookupKey(albumTitle, primaryArtistName)]
                val albumId = existingAlbumMatch?.id
                    ?: syntheticAlbumId(albumMeta?.albumKey ?: albumLookupKey(albumTitle, primaryArtistName))

                val artistRefs = mutableListOf<ArtistRef>()
                if (artistsList.isEmpty()) {
                    val existingArtist = existingArtistByName[primaryArtistName.trim().lowercase()]
                    val artistId = existingArtist?.id ?: syntheticArtistId(primaryArtistName)
                    artistRefs += ArtistRef(id = artistId, name = primaryArtistName, isPrimary = true)
                    val acc = artistBuilders.getOrPut(artistId) {
                        MutableArtistAccumulator(
                            id = artistId,
                            name = existingArtist?.name ?: primaryArtistName,
                            imageUrl = existingArtist?.imageUrl,
                            customImageUri = existingArtist?.customImageUri,
                            baseSongIds = localArtistSongIdsByArtist[artistId]?.toSet() ?: emptySet()
                        )
                    }
                    acc.songIds += songId
                    crossRefs += SongArtistCrossRef(songId = songId, artistId = artistId, isPrimary = true)
                } else {
                    artistsList.forEachIndexed { index, artistDto ->
                        val cleanName = artistDto.name.trim().ifBlank { "Unknown Artist" }
                        val existingArtist = existingArtistByName[cleanName.lowercase()]
                        val artistId = existingArtist?.id
                            ?: syntheticArtistId(artistDto.spotifyId ?: cleanName)
                        val isPrimary = index == 0
                        artistRefs += ArtistRef(id = artistId, name = cleanName, isPrimary = isPrimary)
                        val acc = artistBuilders.getOrPut(artistId) {
                            MutableArtistAccumulator(
                                id = artistId,
                                name = existingArtist?.name ?: cleanName,
                                imageUrl = existingArtist?.imageUrl ?: artistDto.bestImageUrl(),
                                customImageUri = existingArtist?.customImageUri,
                                baseSongIds = localArtistSongIdsByArtist[artistId]?.toSet() ?: emptySet()
                            )
                        }
                        if (acc.imageUrl.isNullOrBlank()) {
                            acc.imageUrl = artistDto.bestImageUrl()
                        }
                        acc.songIds += songId
                        crossRefs += SongArtistCrossRef(songId = songId, artistId = artistId, isPrimary = isPrimary)
                    }
                }

                val primaryArtistId = artistRefs.first().id
                val albumAcc = albumBuilders.getOrPut(albumId) {
                    MutableAlbumAccumulator(
                        id = albumId,
                        title = existingAlbumMatch?.title ?: albumTitle,
                        artistName = existingAlbumMatch?.artistName ?: primaryArtistName,
                        artistId = existingAlbumMatch?.artistId ?: primaryArtistId,
                        albumArtist = existingAlbumMatch?.albumArtist ?: primaryArtistName,
                        artworkUrl = existingAlbumMatch?.albumArtUriString?.takeIf { it.isNotBlank() } ?: artworkUrl,
                        year = existingAlbumMatch?.year?.takeIf { it > 0 } ?: albumYear,
                        dateAdded = existingAlbumMatch?.dateAdded ?: now,
                        baseSongCount = localAlbumSongCounts[albumId] ?: 0
                    )
                }
                if (albumAcc.artworkUrl.isNullOrBlank() && !artworkUrl.isNullOrBlank()) {
                    albumAcc.artworkUrl = artworkUrl
                }
                albumAcc.songCount += 1

                unifiedSongs += SongEntity(
                    id = songId,
                    title = track.name,
                    artistName = combinedArtistName,
                    artistId = primaryArtistId,
                    albumArtist = primaryArtistName,
                    albumName = albumTitle,
                    albumId = albumId,
                    contentUriString = "vibes://track/${track.spotifyId}",
                    albumArtUriString = artworkUrl,
                    duration = track.durationMs,
                    genre = genre,
                    filePath = "",
                    parentDirectoryPath = "",
                    trackNumber = track.trackNumber,
                    discNumber = track.discNumber,
                    year = albumYear,
                    dateAdded = existing?.dateAdded ?: now,
                    mimeType = "audio/mpeg",
                    artistsJson = serializeArtistRefs(artistRefs),
                    sourceType = SourceType.VIBES,
                    vibesResolutionStatus = VibesResolutionStatus.RESOLVED
                )
            }

            val incomingSongIds = unifiedSongs.map { it.id }.toSet()
            val existingVibesSongIds = musicDao.getAllVibesSongIds()
            val deletedSongIds = existingVibesSongIds.filter { it !in incomingSongIds }

            val incomingSpotifyIds = vibesEntities.map { it.spotifyId }.toSet()
            val removedSpotifyIds = existingLocalMatches.keys.filter { it !in incomingSpotifyIds }
            if (removedSpotifyIds.isNotEmpty()) {
                vibesDao.deleteBySpotifyIds(removedSpotifyIds)
            }
            vibesDao.upsertSongs(vibesEntities)

            val albumEntities = albumBuilders.values.map {
                AlbumEntity(
                    id = it.id,
                    title = it.title,
                    artistName = it.artistName,
                    artistId = it.artistId,
                    albumArtUriString = it.artworkUrl,
                    songCount = it.baseSongCount + it.songCount,
                    dateAdded = it.dateAdded,
                    year = it.year,
                    albumArtist = it.albumArtist
                )
            }

            val artistEntities = artistBuilders.values.map {
                ArtistEntity(
                    id = it.id,
                    name = it.name,
                    trackCount = (it.baseSongIds + it.songIds).size,
                    imageUrl = it.imageUrl,
                    customImageUri = it.customImageUri
                )
            }

            musicDao.incrementalSyncMusicData(
                songs = unifiedSongs,
                albums = albumEntities,
                artists = artistEntities,
                crossRefs = crossRefs.distinctBy { it.songId to it.artistId },
                deletedSongIds = deletedSongIds
            )

            userPreferencesRepository.setVibesLastSyncTime(System.currentTimeMillis())

            _syncState.update {
                it.copy(
                    isSyncing = false,
                    statusMessage = "Synced ${vibesEntities.size} tracks from Vibes",
                    processedCount = vibesEntities.size,
                    totalCount = vibesEntities.size,
                    lastError = null
                )
            }
            Result.success(vibesEntities.size)
        } catch (e: Exception) {
            Timber.e(e, "Failed to sync Vibes library")
            val reason = e.localizedMessage?.takeIf { it.isNotBlank() } ?: e.javaClass.simpleName
            _syncState.update {
                it.copy(
                    isSyncing = false,
                    lastError = "Sync error ($reason)"
                )
            }
            Result.failure(e)
        }
    }

    suspend fun downloadTrack(song: Song): Result<Uri> = withContext(Dispatchers.IO) {
        val spotifyId = song.vibesSpotifyId
            ?: song.contentUriString.takeIf { it.startsWith("vibes://track/") }
                ?.removePrefix("vibes://track/")
            ?: return@withContext Result.failure(IllegalArgumentException("Not a Vibes track"))

        _downloadingSpotifyIds.update { it + spotifyId }
        var insertedUri: Uri? = null
        var tempAudioFile: File? = null

        try {
            val cachedEntity = vibesDao.getBySpotifyId(spotifyId)
            val cleanTitle = cachedEntity?.title?.takeIf { it.isNotBlank() } ?: song.title
            val cleanArtist = cachedEntity?.artist?.takeIf { it.isNotBlank() } ?: song.displayArtist
            val cleanAlbum = cachedEntity?.album?.takeIf { it.isNotBlank() && it != "Vibes Singles" }
                ?: song.album.takeIf { it.isNotBlank() }
                ?: cachedEntity?.album
                ?: "Vibes Singles"
            val cleanAlbumArtist = song.albumArtist?.takeIf { it.isNotBlank() }
                ?: song.primaryArtist.name.takeIf { it.isNotBlank() }
                ?: cleanArtist
            val cleanGenre = cachedEntity?.genre ?: song.genre
            val cleanTrackNumber = cachedEntity?.trackNumber?.takeIf { it > 0 } ?: song.trackNumber
            val cleanDiscNumber = cachedEntity?.discNumber?.takeIf { it > 0 } ?: song.discNumber
            val cleanYear = cachedEntity?.year?.takeIf { it > 0 } ?: song.year
            val cleanArtworkUrl = cachedEntity?.artworkUrl?.takeIf { it.isNotBlank() }
                ?: song.albumArtUriString

            val url = getDownloadUrl(spotifyId)
            val request = Request.Builder().url(url).get().build()

            transferClient.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    throw IOException("Download failed with HTTP ${response.code}")
                }
                val body = response.body ?: throw IOException("Empty download response")
                val mimeType = response.header("Content-Type")
                    ?.substringBefore(';')
                    ?.takeIf { it.startsWith("audio/") }
                    ?: song.mimeType?.takeIf { it.startsWith("audio/") }
                    ?: "audio/mpeg"
                val extension = extensionForMime(mimeType)
                val safeTitle = sanitizeFileName(cleanTitle.ifBlank { spotifyId })
                val displayName = "$safeTitle.$extension"

                // 1. Download into a private temp file first so we can stamp clean Vibes tags
                //    and cover art before MediaStore / SyncWorker indexes the file.
                val downloadFile = File.createTempFile("vibes_dl_", ".$extension", context.cacheDir)
                tempAudioFile = downloadFile
                downloadFile.outputStream().use { output ->
                    body.byteStream().use { input ->
                        input.copyTo(output, bufferSize = 32 * 1024)
                    }
                }
                if (downloadFile.length() == 0L) {
                    throw IOException("Downloaded audio file is empty")
                }

                // 2. Fetch album cover art and write clean embedded metadata tags.
                val artworkData = fetchArtworkBytes(cleanArtworkUrl)
                writeCleanTagsToFile(
                    audioFile = downloadFile,
                    title = cleanTitle,
                    artist = cleanArtist,
                    album = cleanAlbum,
                    albumArtist = cleanAlbumArtist,
                    genre = cleanGenre,
                    trackNumber = cleanTrackNumber,
                    discNumber = cleanDiscNumber,
                    year = cleanYear,
                    artwork = artworkData
                )

                // 3. Publish cleanly tagged audio into public Music/Vibes via MediaStore.
                val resolver = context.contentResolver
                val values = ContentValues().apply {
                    put(MediaStore.Audio.Media.DISPLAY_NAME, displayName)
                    put(MediaStore.Audio.Media.MIME_TYPE, mimeType)
                    put(MediaStore.Audio.Media.TITLE, cleanTitle)
                    put(MediaStore.Audio.Media.ARTIST, cleanArtist)
                    put(MediaStore.Audio.Media.ALBUM, cleanAlbum)
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                        put(MediaStore.Audio.Media.ALBUM_ARTIST, cleanAlbumArtist)
                    }
                    if (cleanTrackNumber > 0) {
                        val encodedTrack = ((cleanDiscNumber ?: 0) * 1000) + cleanTrackNumber
                        put(MediaStore.Audio.Media.TRACK, encodedTrack)
                    }
                    if (cleanYear > 0) {
                        put(MediaStore.Audio.Media.YEAR, cleanYear)
                    }
                    put(
                        MediaStore.Audio.Media.RELATIVE_PATH,
                        "${Environment.DIRECTORY_MUSIC}/$DOWNLOAD_SUBFOLDER"
                    )
                    put(MediaStore.Audio.Media.IS_PENDING, 1)
                }

                val targetUri = resolver.insert(MediaStore.Audio.Media.EXTERNAL_CONTENT_URI, values)
                    ?: throw IOException("Could not create MediaStore entry in Music/$DOWNLOAD_SUBFOLDER")
                insertedUri = targetUri

                resolver.openOutputStream(targetUri)?.use { output ->
                    downloadFile.inputStream().use { input ->
                        input.copyTo(output, bufferSize = 32 * 1024)
                    }
                } ?: throw IOException("Failed to open MediaStore output stream")

                val publishValues = ContentValues().apply {
                    put(MediaStore.Audio.Media.IS_PENDING, 0)
                }
                resolver.update(targetUri, publishValues, null, null)

                val mediaInfo = queryPublishedMediaInfo(targetUri)
                if (!mediaInfo?.filePath.isNullOrBlank()) {
                    MediaScannerConnection.scanFile(
                        context,
                        arrayOf(mediaInfo!!.filePath),
                        arrayOf(mimeType),
                        null
                    )
                }

                val localSongId = mediaInfo?.id ?: runCatching { ContentUris.parseId(targetUri) }.getOrNull()
                if (localSongId != null && localSongId > 0L) {
                    val updatedEntity = (cachedEntity ?: VibesSongEntity(
                        spotifyId = spotifyId,
                        title = cleanTitle,
                        artist = cleanArtist,
                        album = cleanAlbum,
                        durationMs = song.duration,
                        trackNumber = cleanTrackNumber,
                        discNumber = cleanDiscNumber,
                        year = cleanYear,
                        genre = cleanGenre,
                        artworkUrl = cleanArtworkUrl
                    )).copy(localSongId = localSongId)
                    vibesDao.upsertSong(updatedEntity)

                        val mediaDateAddedMs = mediaInfo?.dateModifiedMs ?: System.currentTimeMillis()
                        replaceCloudSongWithDownloadedLocal(
                        cloudSpotifyId = spotifyId,
                        localSongId = localSongId,
                        contentUri = targetUri,
                        filePath = mediaInfo?.filePath.orEmpty(),
                        mediaStoreAlbumId = mediaInfo?.albumId,
                        mediaDateModifiedMs = mediaDateAddedMs,
                        title = cleanTitle,
                        artistName = cleanArtist,
                        albumName = cleanAlbum,
                        albumArtist = cleanAlbumArtist,
                        durationMs = song.duration,
                        genre = cleanGenre,
                        trackNumber = cleanTrackNumber,
                        discNumber = cleanDiscNumber,
                        year = cleanYear,
                        mimeType = mimeType,
                        songArtists = song.artists,
                        fallbackArtworkUri = cleanArtworkUrl
                    )
                }

                WorkManager.getInstance(context).enqueue(SyncWorker.incrementalSyncWork())
                Result.success(targetUri)
            }
        } catch (e: Exception) {
            insertedUri?.let { uri ->
                runCatching { context.contentResolver.delete(uri, null, null) }
            }
            Timber.e(e, "Failed to download Vibes track $spotifyId")
            Result.failure(e)
        } finally {
            runCatching { tempAudioFile?.delete() }
            _downloadingSpotifyIds.update { it - spotifyId }
        }
    }

    suspend fun backupTrack(song: Song): Result<VibesBackupOutcome> = withContext(Dispatchers.IO) {
        if (song.contentUriString.startsWith("vibes://")) {
            return@withContext Result.success(VibesBackupOutcome.AlreadyBackedUp)
        }

        val localId = song.id.toLongOrNull()
        if (localId != null) {
            _backingUpLocalSongIds.update { it + localId }
        }

        var tempFile: File? = null
        try {
            val baseUrl = getNormalizedBaseUrl()
            val cachedResolution = localId?.let { vibesLocalSyncCacheDao.getBySongId(it) }
            val cachedTrackFromResolution = cachedResolution
                ?.takeIf { it.status == VibesResolutionStatus.RESOLVED && !it.cachedTrackJson.isNullOrBlank() }
                ?.cachedTrackJson
                ?.let { runCatching { gson.fromJson(it, VibesTrackDto::class.java) }.getOrNull() }
                ?.takeIf { it.spotifyId.isNotBlank() }

            val trackMetadata = cachedTrackFromResolution
                ?: resolveSpotifyMetadata(baseUrl, song)
                ?: throw IOException("No metadata match found for \"${song.title}\"")

            if (localId != null && cachedTrackFromResolution == null) {
                val localEntity = musicDao.getSongByIdOnce(localId)
                if (localEntity != null) {
                    val primaryArtName = trackMetadata.artists.orEmpty().firstOrNull()?.name?.trim().orEmpty()
                    val combinedArtists = trackMetadata.artists.orEmpty()
                        .map { it.name.trim() }.filter { it.isNotEmpty() }.joinToString(", ")
                    val resolvedAlbum = trackMetadata.album?.name?.takeIf { it.isNotBlank() } ?: "Vibes Singles"
                    val resolvedArt = trackMetadata.album?.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
                        ?: trackMetadata.images?.firstOrNull()?.url
                    vibesLocalSyncCacheDao.upsert(
                        VibesLocalSyncCacheEntity(
                            localSongId = localId,
                            filePath = localEntity.filePath,
                            dateModified = localEntity.dateAdded,
                            status = VibesResolutionStatus.RESOLVED,
                            spotifyId = trackMetadata.spotifyId,
                            title = trackMetadata.name.ifBlank { localEntity.title },
                            artist = combinedArtists.ifBlank { localEntity.artistName },
                            album = resolvedAlbum,
                            albumArtist = primaryArtName.ifBlank { localEntity.albumArtist },
                            trackNumber = trackMetadata.trackNumber.takeIf { it > 0 } ?: localEntity.trackNumber,
                            discNumber = trackMetadata.discNumber?.takeIf { it > 0 } ?: localEntity.discNumber,
                            year = parseYear(trackMetadata.album?.releaseDate ?: trackMetadata.releaseDate)
                                .takeIf { it > 0 } ?: localEntity.year,
                            genre = trackMetadata.artists?.firstOrNull()?.genres?.firstOrNull() ?: localEntity.genre,
                            artworkUrl = resolvedArt,
                            cachedTrackJson = gson.toJson(trackMetadata)
                        )
                    )
                    musicDao.updateVibesResolutionStatus(listOf(localId), VibesResolutionStatus.RESOLVED)
                }
            }

            val check = apiService.checkBackup("$baseUrl/api/tracks/checkbackup/${Uri.encode(trackMetadata.spotifyId)}")
            if (check.isUploaded) {
                vibesDao.upsertSong(trackMetadata.toVibesSongEntity(localSongId = localId))
                removeCloudDuplicateIfPresent(trackMetadata.spotifyId, localId)
                return@withContext Result.success(VibesBackupOutcome.AlreadyBackedUp)
            }

            val uploadSource = resolveUploadSourceFile(song)?.also {
                if (it.isTemporary) tempFile = it.file
            } ?: throw IOException("Cannot read local audio file for \"${song.title}\"")

            val mediaType = (song.mimeType ?: "audio/mpeg").toMediaTypeOrNull()
            val fileBody = uploadSource.file.asRequestBody(mediaType)
            val filePart = MultipartBody.Part.createFormData(
                name = "file",
                filename = uploadSource.file.name,
                body = fileBody
            )
            val metadataBody = gson.toJson(trackMetadata)
                .toRequestBody("application/json".toMediaType())

            val uploadResponse = apiService.uploadTrack(
                url = "$baseUrl/api/tracks/upload",
                file = filePart,
                metadata = metadataBody
            )
            if (!uploadResponse.isSuccessful) {
                throw IOException("Upload failed with HTTP ${uploadResponse.code()}")
            }

            vibesDao.upsertSong(trackMetadata.toVibesSongEntity(localSongId = localId))
            removeCloudDuplicateIfPresent(trackMetadata.spotifyId, localId)
            Result.success(VibesBackupOutcome.Uploaded)
        } catch (e: Exception) {
            Timber.e(e, "Failed to back up song '${song.title}' to Vibes")
            Result.failure(e)
        } finally {
            runCatching { tempFile?.delete() }
            if (localId != null) {
                _backingUpLocalSongIds.update { it - localId }
            }
        }
    }

    suspend fun backupAllLocalSongs(): Result<VibesBackupSummary> = withContext(Dispatchers.IO) {
        if (_syncState.value.isBackingUp) {
            return@withContext Result.success(VibesBackupSummary(0, 0, 0))
        }

        _syncState.update {
            it.copy(
                isBackingUp = true,
                statusMessage = "Scanning local songs...",
                processedCount = 0,
                totalCount = 0,
                lastError = null
            )
        }

        try {
            val baseUrl = getNormalizedBaseUrl()
            val allLocal = musicDao.getAllSongsList()
                .filter { it.sourceType == SourceType.LOCAL }
            if (allLocal.any { it.vibesResolutionStatus == VibesResolutionStatus.PENDING }) {
                resolvePendingLocalSongs(
                    baseUrl = baseUrl,
                    cloudTracks = emptyList(),
                    cloudFallbackAlbums = FallbackAlbumLookup(emptyMap(), emptyMap()),
                    updateSyncProgress = false
                )
            }

            val alreadyLinkedIds = vibesDao.getBackedUpLocalSongIdsOnce().toSet()
            val resolvedSongsToBackup = musicDao.getAllSongsList()
                .filter {
                    it.sourceType == SourceType.LOCAL &&
                        it.vibesResolutionStatus == VibesResolutionStatus.RESOLVED &&
                        it.id !in alreadyLinkedIds
                }

            val total = resolvedSongsToBackup.size
            if (total == 0) {
                _syncState.update {
                    it.copy(
                        isBackingUp = false,
                        statusMessage = "All resolved local songs are already backed up",
                        processedCount = 0,
                        totalCount = 0
                    )
                }
                return@withContext Result.success(VibesBackupSummary(0, 0, 0))
            }

            var uploaded = 0
            var skipped = 0
            var failed = 0

            resolvedSongsToBackup.forEachIndexed { index, entity ->
                _syncState.update {
                    it.copy(
                        statusMessage = "Backing up ${entity.title} (${index + 1}/$total)",
                        processedCount = index + 1,
                        totalCount = total
                    )
                }

                val result = backupTrack(entity.toSong())
                result.onSuccess { outcome ->
                    when (outcome) {
                        VibesBackupOutcome.Uploaded -> uploaded++
                        VibesBackupOutcome.AlreadyBackedUp -> skipped++
                    }
                }.onFailure {
                    failed++
                }
            }

            if (uploaded > 0) {
                syncLibrary()
            }

            _syncState.update {
                it.copy(
                    isBackingUp = false,
                    statusMessage = "Backup finished: $uploaded uploaded, $skipped existing, $failed failed",
                    processedCount = total,
                    totalCount = total
                )
            }

            Result.success(VibesBackupSummary(uploaded, skipped, failed))
        } catch (e: Exception) {
            Timber.e(e, "Failed batch backup to Vibes")
            val reason = e.localizedMessage?.takeIf { it.isNotBlank() } ?: e.javaClass.simpleName
            _syncState.update {
                it.copy(
                    isBackingUp = false,
                    lastError = "Backup error ($reason)"
                )
            }
            Result.failure(e)
        }
    }

    private suspend fun removeCloudDuplicateIfPresent(spotifyId: String, localSongId: Long?) {
        val syntheticId = syntheticTrackId(spotifyId)
        val cloudSong = musicDao.getSongByIdOnce(syntheticId) ?: return
        if (cloudSong.sourceType == SourceType.VIBES) {
            if (localSongId != null) {
                migrateCloudUserStateToLocal(syntheticId, localSongId)
            }
            musicDao.incrementalSyncMusicData(
                songs = emptyList(),
                albums = emptyList(),
                artists = emptyList(),
                crossRefs = emptyList(),
                deletedSongIds = listOf(syntheticId)
            )
        }
    }

    private fun existingSongsByIdSet(songs: List<SongEntity>): Set<Long> =
        songs.asSequence().filter { it.sourceType == SourceType.VIBES }.mapTo(HashSet()) { it.id }

    private suspend fun migrateCloudUserStateToLocal(cloudSongId: Long, localSongId: Long): Boolean {
        val wasFavInTable = favoritesDao.isFavorite(cloudSongId) == true
        val wasFavInSong = musicDao.getSongByIdOnce(cloudSongId)?.isFavorite == true
        val wasFavorite = wasFavInTable || wasFavInSong
        if (wasFavorite) {
            favoritesDao.setFavorite(FavoritesEntity(songId = localSongId, isFavorite = true))
            favoritesDao.removeFavorite(cloudSongId)
            musicDao.setFavoriteStatus(localSongId, true)
        }
        runCatching {
            localPlaylistDao.replaceSongId(cloudSongId.toString(), localSongId.toString())
        }.onFailure { error ->
            Timber.w(error, "Failed to migrate playlist references from $cloudSongId to $localSongId")
        }
        return wasFavorite
    }

    private suspend fun replaceCloudSongWithDownloadedLocal(
        cloudSpotifyId: String,
        localSongId: Long,
        contentUri: Uri,
        filePath: String,
        mediaStoreAlbumId: Long?,
        mediaDateModifiedMs: Long,
        title: String,
        artistName: String,
        albumName: String,
        albumArtist: String,
        durationMs: Long,
        genre: String?,
        trackNumber: Int,
        discNumber: Int?,
        year: Int,
        mimeType: String,
        songArtists: List<ArtistRef>,
        fallbackArtworkUri: String?
    ) {
        val syntheticId = syntheticTrackId(cloudSpotifyId)
        val wasFavorite = migrateCloudUserStateToLocal(syntheticId, localSongId)
        val now = mediaDateModifiedMs

        val parentDir = filePath.takeIf { it.isNotBlank() }?.let { File(it).parent }
            ?: "${Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_MUSIC).absolutePath}/$DOWNLOAD_SUBFOLDER"

        val existingArtists = musicDao.getAllArtistsListRaw()
        val existingArtistByName = existingArtists.associateBy { it.name.trim().lowercase() }
        var nextNewArtistId = (existingArtists.maxOfOrNull { it.id.coerceAtLeast(0L) } ?: 0L) + 1L

        val parsedArtistNames = if (songArtists.isNotEmpty()) {
            songArtists.map { it.name.trim() }.filter { it.isNotBlank() }
        } else {
            artistName.split(',').map { it.trim() }.filter { it.isNotBlank() }
        }.ifEmpty { listOf("Unknown Artist") }

        val resolvedArtists = mutableListOf<ArtistEntity>()
        val resolvedRefs = mutableListOf<ArtistRef>()
        val resolvedCrossRefs = mutableListOf<SongArtistCrossRef>()

        parsedArtistNames.forEachIndexed { index, rawName ->
            val cleanName = rawName.ifBlank { "Unknown Artist" }
            val matchedExisting = existingArtistByName[cleanName.lowercase()]
            val artistId = matchedExisting?.id ?: nextNewArtistId++
            val isPrimary = index == 0
            resolvedRefs += ArtistRef(
                id = artistId,
                name = matchedExisting?.name ?: cleanName,
                isPrimary = isPrimary
            )
            resolvedCrossRefs += SongArtistCrossRef(
                songId = localSongId,
                artistId = artistId,
                isPrimary = isPrimary
            )
            resolvedArtists += ArtistEntity(
                id = artistId,
                name = matchedExisting?.name ?: cleanName,
                trackCount = 0, // populated from exact song count below
                imageUrl = matchedExisting?.imageUrl,
                customImageUri = matchedExisting?.customImageUri
            )
        }

        val primaryArtist = resolvedRefs.first()
        val existingAlbums = musicDao.getAllAlbumsList(emptyList(), false, 0)
        val existingAlbum = existingAlbums.firstOrNull {
            it.id == mediaStoreAlbumId ||
                (it.id > 0L && it.title.trim().equals(albumName.trim(), ignoreCase = true) &&
                    (it.artistName.trim().equals(albumArtist.trim(), ignoreCase = true) ||
                        it.albumArtist?.trim().equals(albumArtist.trim(), ignoreCase = true)))
        }
        val finalAlbumId = existingAlbum?.id
            ?: mediaStoreAlbumId?.takeIf { it > 0L }
            ?: localSongId

        val allSongsNow = musicDao.getAllSongsList()
        val allCrossRefsNow = musicDao.getAllSongArtistCrossRefsList()

        val albumSongCount = allSongsNow.count {
            it.albumId == finalAlbumId && it.id != syntheticId && it.id != localSongId
        } + 1

        val finalArtistEntities = resolvedArtists.distinctBy { it.id }.map { artist ->
            val exactCount = allCrossRefsNow
                .asSequence()
                .filter { it.artistId == artist.id && it.songId != syntheticId && it.songId != localSongId }
                .map { it.songId }
                .distinct()
                .count() + 1
            artist.copy(trackCount = exactCount)
        }

        val artUriString = if (filePath.isNotBlank()) {
            LocalArtworkUri.buildSongUri(localSongId)
        } else {
            fallbackArtworkUri
        }

        val albumEntity = AlbumEntity(
            id = finalAlbumId,
            title = existingAlbum?.title ?: albumName,
            artistName = existingAlbum?.artistName ?: albumArtist,
            artistId = existingAlbum?.artistId ?: primaryArtist.id,
            albumArtUriString = existingAlbum?.albumArtUriString?.takeIf { it.isNotBlank() } ?: artUriString,
            songCount = albumSongCount,
            dateAdded = existingAlbum?.dateAdded ?: now,
            year = existingAlbum?.year?.takeIf { it > 0 } ?: year,
            albumArtist = existingAlbum?.albumArtist ?: albumArtist
        )

        val localSong = SongEntity(
            id = localSongId,
            title = title,
            artistName = artistName,
            artistId = primaryArtist.id,
            albumArtist = albumArtist,
            albumName = albumName,
            albumId = finalAlbumId,
            contentUriString = contentUri.toString(),
            albumArtUriString = artUriString,
            duration = durationMs,
            genre = genre,
            filePath = filePath,
            parentDirectoryPath = parentDir,
            trackNumber = trackNumber,
            discNumber = discNumber,
            year = year,
            dateAdded = now,
            isFavorite = wasFavorite,
            mimeType = mimeType,
            artistsJson = serializeArtistRefs(resolvedRefs),
            sourceType = SourceType.LOCAL,
            vibesResolutionStatus = VibesResolutionStatus.RESOLVED
        )

        musicDao.incrementalSyncMusicData(
            songs = listOf(localSong),
            albums = listOf(albumEntity),
            artists = finalArtistEntities,
            crossRefs = resolvedCrossRefs.distinctBy { it.songId to it.artistId },
            deletedSongIds = listOf(syntheticId)
        )

        vibesLocalSyncCacheDao.upsert(
            VibesLocalSyncCacheEntity(
                localSongId = localSongId,
                filePath = filePath,
                dateModified = mediaDateModifiedMs,
                status = VibesResolutionStatus.RESOLVED,
                spotifyId = cloudSpotifyId,
                title = title,
                artist = artistName,
                album = albumName,
                albumArtist = albumArtist,
                trackNumber = trackNumber,
                discNumber = discNumber,
                year = year,
                genre = genre,
                artworkUrl = fallbackArtworkUri
            )
        )
    }

    private fun fetchArtworkBytes(artworkUrl: String?): DownloadedArtwork? {
        val url = artworkUrl?.trim()?.takeIf {
            it.startsWith("http://", ignoreCase = true) || it.startsWith("https://", ignoreCase = true)
        } ?: return null

        return runCatching {
            val req = Request.Builder().url(url).get().build()
            transferClient.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) return@use null
                val bytes = resp.body?.bytes()?.takeIf { it.isNotEmpty() } ?: return@use null
                val mime = resp.header("Content-Type")
                    ?.substringBefore(';')
                    ?.takeIf { it.startsWith("image/") }
                    ?: "image/jpeg"
                DownloadedArtwork(bytes = bytes, mimeType = mime)
            }
        }.getOrNull()
    }

    private fun writeCleanTagsToFile(
        audioFile: File,
        title: String,
        artist: String,
        album: String,
        albumArtist: String,
        genre: String?,
        trackNumber: Int,
        discNumber: Int?,
        year: Int,
        artwork: DownloadedArtwork?
    ) {
        val tagLibOk = runCatching {
            val existing = ParcelFileDescriptor.open(audioFile, ParcelFileDescriptor.MODE_READ_ONLY).use { fd ->
                TagLib.getMetadata(fd.detachFd())
            }
            val map = HashMap<String, Array<String>>().apply {
                existing?.propertyMap.orEmpty().forEach { (key, value) ->
                    if (key.startsWith("REPLAYGAIN_", ignoreCase = true) ||
                        key.equals("LYRICS", ignoreCase = true) ||
                        key.equals("UNSYNCEDLYRICS", ignoreCase = true)
                    ) {
                        put(key, value)
                    }
                }
                put("TITLE", arrayOf(title))
                put("ARTIST", arrayOf(artist))
                put("ALBUM", arrayOf(album))
                if (albumArtist.isNotBlank()) {
                    put("ALBUMARTIST", arrayOf(albumArtist))
                }
                if (!genre.isNullOrBlank()) {
                    put("GENRE", arrayOf(genre))
                }
                if (trackNumber > 0) {
                    put("TRACKNUMBER", arrayOf(trackNumber.toString()))
                }
                if (discNumber != null && discNumber > 0) {
                    put("DISCNUMBER", arrayOf(discNumber.toString()))
                }
                if (year > 0) {
                    put("DATE", arrayOf(year.toString()))
                }
            }

            val savedProps = ParcelFileDescriptor.open(audioFile, ParcelFileDescriptor.MODE_READ_WRITE).use { fd ->
                TagLib.savePropertyMap(fd.detachFd(), map)
            }
            val savedPics = if (artwork != null) {
                val pic = Picture(
                    data = artwork.bytes,
                    description = "Front Cover",
                    pictureType = "Front Cover",
                    mimeType = artwork.mimeType
                )
                ParcelFileDescriptor.open(audioFile, ParcelFileDescriptor.MODE_READ_WRITE).use { fd ->
                    TagLib.savePictures(fd.detachFd(), arrayOf(pic))
                }
            } else {
                true
            }
            savedProps && savedPics
        }.getOrDefault(false)

        if (tagLibOk) {
            runCatching {
                RandomAccessFile(audioFile, "rw").use { it.fd.sync() }
            }
            return
        }

        // JAudioTagger fallback when TagLib cannot modify or attach artwork
        runCatching {
            val jAudioFile = AudioFileIO.read(audioFile)
            val tag = jAudioFile.tag ?: jAudioFile.createDefaultTag().also { jAudioFile.tag = it }
            runCatching { tag.deleteField(FieldKey.COMMENT) }
            tag.setField(FieldKey.TITLE, title)
            tag.setField(FieldKey.ARTIST, artist)
            tag.setField(FieldKey.ALBUM, album)
            if (albumArtist.isNotBlank()) {
                tag.setField(FieldKey.ALBUM_ARTIST, albumArtist)
            }
            if (!genre.isNullOrBlank()) {
                tag.setField(FieldKey.GENRE, genre)
            }
            if (trackNumber > 0) {
                tag.setField(FieldKey.TRACK, trackNumber.toString())
            }
            if (discNumber != null && discNumber > 0) {
                tag.setField(FieldKey.DISC_NO, discNumber.toString())
            }
            if (year > 0) {
                tag.setField(FieldKey.YEAR, year.toString())
            }

            if (artwork != null) {
                runCatching { tag.deleteArtworkField() }
                val androidArt = AndroidArtwork()
                androidArt.binaryData = artwork.bytes
                androidArt.mimeType = artwork.mimeType
                androidArt.pictureType = 3
                val opts = BitmapFactory.Options().apply { inJustDecodeBounds = true }
                BitmapFactory.decodeByteArray(artwork.bytes, 0, artwork.bytes.size, opts)
                androidArt.width = opts.outWidth
                androidArt.height = opts.outHeight
                tag.setField(androidArt)
            }
            jAudioFile.commit()
        }.onFailure { error ->
            Timber.w(error, "Failed to embed clean Vibes tags into downloaded file")
        }
    }

    private fun queryPublishedMediaInfo(uri: Uri): PublishedMediaInfo? {
        val projection = arrayOf(
            MediaStore.Audio.Media._ID,
            MediaStore.Audio.Media.DATA,
            MediaStore.Audio.Media.ALBUM_ID,
            MediaStore.Audio.Media.DATE_MODIFIED
        )
        return runCatching {
            context.contentResolver.query(uri, projection, null, null, null)?.use { cursor ->
                if (!cursor.moveToFirst()) return@use null
                val id = cursor.getLong(cursor.getColumnIndexOrThrow(MediaStore.Audio.Media._ID))
                val data = cursor.getString(cursor.getColumnIndexOrThrow(MediaStore.Audio.Media.DATA))
                val albumId = cursor.getLong(cursor.getColumnIndexOrThrow(MediaStore.Audio.Media.ALBUM_ID))
                val dateModSec = cursor.getLong(cursor.getColumnIndexOrThrow(MediaStore.Audio.Media.DATE_MODIFIED))
                val dateModifiedMs = if (dateModSec > 0L) TimeUnit.SECONDS.toMillis(dateModSec) else System.currentTimeMillis()
                PublishedMediaInfo(id = id, filePath = data, albumId = albumId, dateModifiedMs = dateModifiedMs)
            }
        }.getOrNull()
    }

    private fun findMatchingLocalSongId(
        trackTitle: String,
        primaryArtistName: String,
        combinedArtistName: String,
        durationMs: Long,
        localSummaries: List<SongSummary>
    ): Long? {
        val targetTitle = normalizeTrackTitle(trackTitle)
        if (targetTitle.isBlank()) return null

        val targetArtists = buildSet {
            addAll(splitArtistsNormalized(primaryArtistName))
            addAll(splitArtistsNormalized(combinedArtistName))
        }

        fun matchesArtist(localArtistName: String): Boolean {
            if (targetArtists.isEmpty()) return true
            val localArtists = splitArtistsNormalized(localArtistName)
            return localArtists.any { la ->
                targetArtists.any { ta -> la == ta || la.contains(ta) || ta.contains(la) }
            }
        }

        localSummaries.firstOrNull { local ->
            val localTitle = normalizeTrackTitle(local.title)
            if (localTitle != targetTitle) return@firstOrNull false
            if (!matchesArtist(local.artistName)) return@firstOrNull false
            if (durationMs > 0L && local.duration > 0L) {
                kotlin.math.abs(local.duration - durationMs) <= DURATION_MATCH_TOLERANCE_MS
            } else {
                true
            }
        }?.let { return it.id }

        val targetCoreTitle = stripTitleFeaturingAndTags(trackTitle)
        if (targetCoreTitle.isBlank()) return null

        return localSummaries.firstOrNull { local ->
            val localCoreTitle = stripTitleFeaturingAndTags(local.title)
            if (localCoreTitle != targetCoreTitle) return@firstOrNull false
            if (!matchesArtist(local.artistName)) return@firstOrNull false
            durationMs > 0L && local.duration > 0L &&
                kotlin.math.abs(local.duration - durationMs) <= 4_000L
        }?.id
    }

    private fun normalizeTrackTitle(raw: String): String {
        return raw.substringBefore('|')
            .lowercase()
            .replace(Regex("""\s+"""), " ")
            .trim()
    }

    private fun stripTitleFeaturingAndTags(raw: String): String {
        return raw.substringBefore('|')
            .replace(Regex("""\[[^\]]*]"""), " ")
            .replace(Regex("""\(\s*(?:feat|ft|featuring)\.?\b[^)]*\)""", RegexOption.IGNORE_CASE), " ")
            .lowercase()
            .replace(Regex("""\s+"""), " ")
            .trim()
    }

    private fun splitArtistsNormalized(raw: String): Set<String> {
        return raw.split(',', '&', ';', '/')
            .map { it.trim().lowercase() }
            .filter { it.isNotBlank() && it != "unknown artist" }
            .toSet()
    }

    private fun resolveTrackAlbumMeta(
        track: VibesTrackDto,
        fallback: FallbackAlbumLookup
    ): TrackAlbumMeta? {
        track.album?.takeIf { it.name.isNotBlank() }?.let { album ->
            val key = album.spotifyId?.takeIf { it.isNotBlank() }
                ?: album.id.takeIf { it > 0L }?.toString()
            return TrackAlbumMeta(
                albumKey = key?.let { "spotify:$it" },
                albumName = album.name,
                releaseDate = album.releaseDate,
                artworkUrl = album.images?.firstOrNull()?.url
            )
        }

        fallback.bySpotifyId[track.spotifyId]?.let { return it }

        val trackArt = track.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
        val trackRelease = track.releaseDate?.trim().orEmpty()
        if (trackArt != null) {
            track.artists.orEmpty().forEach { artist ->
                fallback.byArtistArtKey[artistArtKey(artist.id, trackArt, trackRelease)]?.let { return it }
                fallback.byArtistArtKey[artistArtKey(artist.id, trackArt, "")]?.let { return it }
            }
        }
        return null
    }

    private suspend fun resolvePendingLocalSongs(
        baseUrl: String,
        cloudTracks: List<VibesTrackDto>,
        cloudFallbackAlbums: FallbackAlbumLookup,
        updateSyncProgress: Boolean
    ) {
        val allExistingSongs = musicDao.getAllSongsList()
        val localSongs = allExistingSongs.filter { it.sourceType == SourceType.LOCAL }
        if (localSongs.isEmpty()) return

        val allCache = vibesLocalSyncCacheDao.getAllOnce()
        val cacheById = allCache.associateBy { it.localSongId }
        val vibesByLocalId = vibesDao.getAllSongsOnce()
            .filter { it.localSongId != null }
            .associateBy { it.localSongId!! }

        val cloudBySpotifyId = cloudTracks
            .filter { it.spotifyId.isNotBlank() }
            .associateBy { it.spotifyId }

        val cacheSyncUpdates = mutableListOf<VibesLocalSyncCacheEntity>()
        val statusSyncResolvedIds = mutableListOf<Long>()
        val statusSyncUnresolvedIds = mutableListOf<Long>()
        val pendingSongs = mutableListOf<SongEntity>()

        for (song in localSongs) {
            val cached = cacheById[song.id]
            val linkedVibes = vibesByLocalId[song.id]
            when {
                linkedVibes != null -> {
                    if (cached == null || cached.status != VibesResolutionStatus.RESOLVED || cached.dateModified != song.dateAdded) {
                        val primaryArt = linkedVibes.artist.split(',').firstOrNull()?.trim().orEmpty()
                        cacheSyncUpdates += VibesLocalSyncCacheEntity(
                            localSongId = song.id,
                            filePath = song.filePath,
                            dateModified = song.dateAdded,
                            status = VibesResolutionStatus.RESOLVED,
                            spotifyId = linkedVibes.spotifyId,
                            title = linkedVibes.title.ifBlank { song.title },
                            artist = linkedVibes.artist.ifBlank { song.artistName },
                            album = linkedVibes.album.ifBlank { song.albumName },
                            albumArtist = primaryArt.ifBlank { song.albumArtist },
                            trackNumber = linkedVibes.trackNumber.takeIf { it > 0 } ?: song.trackNumber,
                            discNumber = linkedVibes.discNumber?.takeIf { it > 0 } ?: song.discNumber,
                            year = linkedVibes.year.takeIf { it > 0 } ?: song.year,
                            genre = linkedVibes.genre ?: song.genre,
                            artworkUrl = linkedVibes.artworkUrl,
                            cachedTrackJson = cached?.cachedTrackJson
                        )
                    }
                    if (song.vibesResolutionStatus != VibesResolutionStatus.RESOLVED) {
                        statusSyncResolvedIds += song.id
                    }
                }
                cached != null && cached.dateModified == song.dateAdded && cached.status != VibesResolutionStatus.PENDING -> {
                    if (cached.status == VibesResolutionStatus.RESOLVED && song.vibesResolutionStatus != VibesResolutionStatus.RESOLVED) {
                        statusSyncResolvedIds += song.id
                    } else if (cached.status == VibesResolutionStatus.UNRESOLVED && song.vibesResolutionStatus != VibesResolutionStatus.UNRESOLVED) {
                        statusSyncUnresolvedIds += song.id
                    }
                }
                else -> {
                    pendingSongs += song
                }
            }
        }

        if (cacheSyncUpdates.isNotEmpty()) {
            vibesLocalSyncCacheDao.upsertAll(cacheSyncUpdates)
        }
        if (statusSyncResolvedIds.isNotEmpty()) {
            musicDao.updateVibesResolutionStatus(statusSyncResolvedIds, VibesResolutionStatus.RESOLVED)
        }
        if (statusSyncUnresolvedIds.isNotEmpty()) {
            musicDao.updateVibesResolutionStatus(statusSyncUnresolvedIds, VibesResolutionStatus.UNRESOLVED)
        }

        if (pendingSongs.isEmpty()) return

        val existingArtistsRaw = musicDao.getAllArtistsListRaw()
        val existingArtistByName = HashMap<String, ArtistEntity>().apply {
            existingArtistsRaw.forEach { put(it.name.trim().lowercase(), it) }
        }
        var nextArtistId = (existingArtistsRaw.maxOfOrNull { it.id.coerceAtLeast(0L) } ?: 0L) + 1L

        val existingAlbumsAll = musicDao.getAllAlbumsList(emptyList(), false, 0)
        val resolvedAlbumIdsInDb = allExistingSongs
            .asSequence()
            .filter { it.sourceType == SourceType.LOCAL && it.vibesResolutionStatus == VibesResolutionStatus.RESOLVED }
            .mapTo(HashSet()) { it.albumId }
        val resolvedAlbumKeyToEntity = LinkedHashMap<String, AlbumEntity>().apply {
            existingAlbumsAll
                .filter { it.id > 0L && it.id in resolvedAlbumIdsInDb }
                .forEach { album ->
                    putIfAbsent(albumLookupKey(album.title, album.artistName), album)
                    album.albumArtist?.takeIf { it.isNotBlank() }?.let { albArt ->
                        putIfAbsent(albumLookupKey(album.title, albArt), album)
                    }
                }
        }
        var nextAlbumId = (existingAlbumsAll.maxOfOrNull { it.id.coerceAtLeast(0L) } ?: 0L) + 1L

        val allExistingCrossRefs = musicDao.getAllSongArtistCrossRefsList()
        val albumSongIdsMap = HashMap<Long, MutableSet<Long>>().apply {
            allExistingSongs.forEach { s ->
                getOrPut(s.albumId) { mutableSetOf() }.add(s.id)
            }
        }
        val artistSongIdsMap = HashMap<Long, MutableSet<Long>>().apply {
            allExistingCrossRefs.forEach { cr ->
                getOrPut(cr.artistId) { mutableSetOf() }.add(cr.songId)
            }
        }
        val existingCloudSongIds = existingSongsByIdSet(allExistingSongs)

        val semaphore = Semaphore(RESOLVE_CONCURRENCY)
        val total = pendingSongs.size
        var completed = 0

        pendingSongs.chunked(RESOLVE_BATCH_SIZE).forEach { batch ->
            val outcomes = coroutineScope {
                batch.map { localSong ->
                    async {
                        semaphore.withPermit {
                            val preMatchedCloud = cloudTracks.firstOrNull { cloudTrack ->
                                VibesTrackMatcher.verifyMatch(
                                    localTitle = localSong.title,
                                    localArtist = localSong.artistName,
                                    localDurationMs = localSong.duration,
                                    filePath = localSong.filePath,
                                    serverTrack = cloudTrack
                                )
                            }
                            if (preMatchedCloud != null) {
                                LocalResolveResult.Matched(localSong, preMatchedCloud)
                            } else {
                                when (val lookup = queryAndVerifySpotifyMetadata(baseUrl, localSong)) {
                                    is MetadataLookupResult.Matched -> LocalResolveResult.Matched(localSong, lookup.track)
                                    MetadataLookupResult.NoMatch -> LocalResolveResult.Unresolved(localSong)
                                    MetadataLookupResult.TransientError -> LocalResolveResult.Transient(localSong)
                                }
                            }
                        }
                    }
                }.awaitAll()
            }

            val updatedSongs = mutableListOf<SongEntity>()
            val updatedAlbums = linkedMapOf<Long, AlbumEntity>()
            val updatedArtists = linkedMapOf<Long, ArtistEntity>()
            val newCrossRefs = mutableListOf<SongArtistCrossRef>()
            val cacheUpserts = mutableListOf<VibesLocalSyncCacheEntity>()
            val unresolvedSongIds = mutableListOf<Long>()
            val cloudDuplicatesToDelete = mutableListOf<Long>()
            val vibesLinksToUpsert = mutableListOf<VibesSongEntity>()

            for (outcome in outcomes) {
                when (outcome) {
                    is LocalResolveResult.Unresolved -> {
                        val s = outcome.song
                        unresolvedSongIds += s.id
                        cacheUpserts += VibesLocalSyncCacheEntity(
                            localSongId = s.id,
                            filePath = s.filePath,
                            dateModified = s.dateAdded,
                            status = VibesResolutionStatus.UNRESOLVED
                        )
                    }
                    is LocalResolveResult.Transient -> Unit // Leave PENDING to retry next online sync
                    is LocalResolveResult.Matched -> {
                        val s = outcome.song
                        val track = outcome.track
                        val artistsList = track.artists.orEmpty()
                        val primaryArtistName = artistsList.firstOrNull()?.name?.trim()?.ifBlank { null }
                            ?: "Unknown Artist"
                        val combinedArtistName = artistsList
                            .map { it.name.trim() }
                            .filter { it.isNotEmpty() }
                            .joinToString(", ")
                            .ifBlank { primaryArtistName }

                        val albumMeta = resolveTrackAlbumMeta(track, cloudFallbackAlbums)
                        val albumTitle = albumMeta?.albumName?.ifBlank { null }
                            ?: track.album?.name?.takeIf { it.isNotBlank() }
                            ?: "Vibes Singles"
                        val resolvedYear = parseYear(albumMeta?.releaseDate ?: track.album?.releaseDate ?: track.releaseDate)
                            .takeIf { it > 0 } ?: s.year
                        val artworkUrl = albumMeta?.artworkUrl?.takeIf { it.isNotBlank() }
                            ?: track.album?.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
                            ?: track.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
                            ?: artistsList.firstOrNull()?.images?.firstOrNull()?.url
                        val genre = artistsList.firstOrNull()?.genres?.firstOrNull()?.takeIf { it.isNotBlank() }
                            ?: s.genre
                        val resolvedTrackNum = track.trackNumber.takeIf { it > 0 } ?: s.trackNumber
                        val resolvedDiscNum = track.discNumber?.takeIf { it > 0 } ?: s.discNumber
                        val resolvedTitle = track.name.ifBlank { s.title }
                        val resolvedArtUri = resolveCachedLocalArtwork(s, artworkUrl)

                        val artistRefs = mutableListOf<ArtistRef>()
                        if (artistsList.isEmpty()) {
                            val existingArt = existingArtistByName[primaryArtistName.lowercase()]
                            val artId = existingArt?.id ?: nextArtistId++
                            val finalArtName = existingArt?.name ?: primaryArtistName
                            val songsSet = artistSongIdsMap.getOrPut(artId) { mutableSetOf() }
                            songsSet.add(s.id)
                            val artEntity = ArtistEntity(
                                id = artId,
                                name = finalArtName,
                                trackCount = songsSet.size,
                                imageUrl = existingArt?.imageUrl,
                                customImageUri = existingArt?.customImageUri
                            )
                            existingArtistByName[finalArtName.lowercase()] = artEntity
                            updatedArtists[artId] = artEntity
                            artistRefs += ArtistRef(id = artId, name = finalArtName, isPrimary = true)
                            newCrossRefs += SongArtistCrossRef(songId = s.id, artistId = artId, isPrimary = true)
                        } else {
                            artistsList.forEachIndexed { index, artistDto ->
                                val cleanName = artistDto.name.trim().ifBlank { "Unknown Artist" }
                                val existingArt = existingArtistByName[cleanName.lowercase()]
                                val artId = existingArt?.id ?: nextArtistId++
                                val finalArtName = existingArt?.name ?: cleanName
                                val isPrimary = index == 0
                                val songsSet = artistSongIdsMap.getOrPut(artId) { mutableSetOf() }
                                songsSet.add(s.id)
                                val artEntity = ArtistEntity(
                                    id = artId,
                                    name = finalArtName,
                                    trackCount = songsSet.size,
                                    imageUrl = existingArt?.imageUrl?.takeIf { it.isNotBlank() } ?: artistDto.bestImageUrl(),
                                    customImageUri = existingArt?.customImageUri
                                )
                                existingArtistByName[finalArtName.lowercase()] = artEntity
                                updatedArtists[artId] = artEntity
                                artistRefs += ArtistRef(id = artId, name = finalArtName, isPrimary = isPrimary)
                                newCrossRefs += SongArtistCrossRef(songId = s.id, artistId = artId, isPrimary = isPrimary)
                            }
                        }

                        val primaryArtistId = artistRefs.first().id
                        val albumKey = albumLookupKey(albumTitle, primaryArtistName)
                        val existingAlbum = resolvedAlbumKeyToEntity[albumKey]
                        val finalAlbumId = existingAlbum?.id ?: nextAlbumId++

                        if (s.albumId != finalAlbumId) {
                            albumSongIdsMap[s.albumId]?.remove(s.id)
                        }
                        val albumSongsSet = albumSongIdsMap.getOrPut(finalAlbumId) { mutableSetOf() }
                        albumSongsSet.add(s.id)

                        val syntheticCloudId = syntheticTrackId(track.spotifyId)
                        if (syntheticCloudId in existingCloudSongIds) {
                            migrateCloudUserStateToLocal(syntheticCloudId, s.id)
                            cloudDuplicatesToDelete += syntheticCloudId
                            albumSongsSet.remove(syntheticCloudId)
                            artistRefs.forEach { artistSongIdsMap[it.id]?.remove(syntheticCloudId) }
                        }

                        val albumEntity = AlbumEntity(
                            id = finalAlbumId,
                            title = existingAlbum?.title ?: albumTitle,
                            artistName = existingAlbum?.artistName ?: primaryArtistName,
                            artistId = existingAlbum?.artistId ?: primaryArtistId,
                            albumArtUriString = resolvedArtUri?.takeIf { it.isNotBlank() }
                                ?: existingAlbum?.albumArtUriString,
                            songCount = albumSongsSet.size,
                            dateAdded = existingAlbum?.dateAdded ?: s.dateAdded,
                            year = existingAlbum?.year?.takeIf { it > 0 } ?: resolvedYear,
                            albumArtist = existingAlbum?.albumArtist ?: primaryArtistName
                        )
                        resolvedAlbumKeyToEntity[albumKey] = albumEntity
                        updatedAlbums[finalAlbumId] = albumEntity

                        updatedSongs += s.copy(
                            title = resolvedTitle,
                            artistName = combinedArtistName,
                            artistId = primaryArtistId,
                            albumArtist = primaryArtistName,
                            albumName = albumEntity.title,
                            albumId = finalAlbumId,
                            albumArtUriString = resolvedArtUri,
                            genre = genre,
                            trackNumber = resolvedTrackNum,
                            discNumber = resolvedDiscNum,
                            year = resolvedYear,
                            artistsJson = serializeArtistRefs(artistRefs),
                            vibesResolutionStatus = VibesResolutionStatus.RESOLVED
                        )

                        cacheUpserts += VibesLocalSyncCacheEntity(
                            localSongId = s.id,
                            filePath = s.filePath,
                            dateModified = s.dateAdded,
                            status = VibesResolutionStatus.RESOLVED,
                            spotifyId = track.spotifyId,
                            title = resolvedTitle,
                            artist = combinedArtistName,
                            album = albumEntity.title,
                            albumArtist = primaryArtistName,
                            trackNumber = resolvedTrackNum,
                            discNumber = resolvedDiscNum,
                            year = resolvedYear,
                            genre = genre,
                            artworkUrl = artworkUrl,
                            cachedTrackJson = gson.toJson(track)
                        )

                        if (track.spotifyId in cloudBySpotifyId) {
                            vibesLinksToUpsert += track.toVibesSongEntity(localSongId = s.id)
                        }
                    }
                }
            }

            if (updatedSongs.isNotEmpty() || cloudDuplicatesToDelete.isNotEmpty()) {
                musicDao.incrementalSyncMusicData(
                    songs = updatedSongs,
                    albums = updatedAlbums.values.toList(),
                    artists = updatedArtists.values.toList(),
                    crossRefs = newCrossRefs.distinctBy { it.songId to it.artistId },
                    deletedSongIds = cloudDuplicatesToDelete.distinct()
                )
            }
            if (unresolvedSongIds.isNotEmpty()) {
                musicDao.updateVibesResolutionStatus(unresolvedSongIds, VibesResolutionStatus.UNRESOLVED)
            }
            if (cacheUpserts.isNotEmpty()) {
                vibesLocalSyncCacheDao.upsertAll(cacheUpserts)
            }
            if (vibesLinksToUpsert.isNotEmpty()) {
                vibesDao.upsertSongs(vibesLinksToUpsert)
            }

            completed += batch.size
            if (updateSyncProgress) {
                _syncState.update {
                    it.copy(
                        statusMessage = "Resolved $completed of $total local songs",
                        processedCount = completed,
                        totalCount = total
                    )
                }
            }
        }
    }

    private suspend fun queryAndVerifySpotifyMetadata(
        baseUrl: String,
        song: SongEntity
    ): MetadataLookupResult {
        val queries = VibesTrackMatcher.buildSearchQueries(
            rawTitle = song.title,
            rawArtist = song.artistName,
            filePath = song.filePath
        )
        if (queries.isEmpty()) return MetadataLookupResult.NoMatch

        var sawTransientError = false
        for (q in queries) {
            try {
                val resp = apiService.searchMetadata(
                    url = "$baseUrl/api/tracks/metadata",
                    title = q
                )
                if (!resp.isSuccessful) {
                    val code = resp.code()
                    if (code == 429) {
                        sawTransientError = true
                        delay(1_200L)
                        break
                    }
                    if (code >= 500) {
                        sawTransientError = true
                    }
                    continue
                }
                val body = resp.body() ?: continue
                if (VibesTrackMatcher.verifyMatch(
                        localTitle = song.title,
                        localArtist = song.artistName,
                        localDurationMs = song.duration,
                        filePath = song.filePath,
                        serverTrack = body
                    )
                ) {
                    return MetadataLookupResult.Matched(body)
                }
            } catch (_: Exception) {
                sawTransientError = true
                break
            }
        }

        return if (sawTransientError) {
            MetadataLookupResult.TransientError
        } else {
            MetadataLookupResult.NoMatch
        }
    }

    private fun resolveCachedLocalArtwork(song: SongEntity, remoteArtworkUrl: String?): String? {
        val isDownloadedByVibes = song.filePath.contains("/$DOWNLOAD_SUBFOLDER/", ignoreCase = true)
        if (isDownloadedByVibes && !song.albumArtUriString.isNullOrBlank()) {
            return song.albumArtUriString
        }
        return remoteArtworkUrl?.takeIf { it.isNotBlank() } ?: song.albumArtUriString
    }

    private suspend fun resolveSpotifyMetadata(baseUrl: String, song: Song): VibesTrackDto? {
        val queries = VibesTrackMatcher.buildSearchQueries(
            rawTitle = song.title,
            rawArtist = song.displayArtist,
            filePath = song.path
        )

        for (q in queries) {
            val resp = apiService.searchMetadata(
                url = "$baseUrl/api/tracks/metadata",
                title = q
            )
            if (resp.isSuccessful) {
                val body = resp.body()
                if (body != null &&
                    VibesTrackMatcher.verifyMatch(
                        localTitle = song.title,
                        localArtist = song.displayArtist,
                        localDurationMs = song.duration,
                        filePath = song.path,
                        serverTrack = body
                    )
                ) {
                    return body
                }
            }
        }
        return null
    }

    private suspend fun fetchAlbumLookup(
        baseUrl: String,
        tracksNeedingAlbum: List<VibesTrackDto>
    ): FallbackAlbumLookup {
        val bySpotifyId = mutableMapOf<String, TrackAlbumMeta>()
        val byArtistArtKey = mutableMapOf<String, TrackAlbumMeta>()
        val neededArtistIds = tracksNeedingAlbum
            .flatMap { it.artists.orEmpty() }
            .mapNotNull { it.id.takeIf { id -> id > 0L } }
            .toSet()

        if (neededArtistIds.isEmpty()) {
            return FallbackAlbumLookup(bySpotifyId, byArtistArtKey)
        }

        val seenAlbumIds = mutableSetOf<Long>()
        for (artistId in neededArtistIds) {
            val albums = runCatching {
                apiService.getArtistAlbums("$baseUrl/api/tracks/artist/$artistId/albums")
            }.getOrDefault(emptyList())

            for (album in albums) {
                if (album.id <= 0L || album.name.isBlank()) continue
                val art = album.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
                val albumKey = album.spotifyId?.takeIf { it.isNotBlank() } ?: album.id.toString()
                val meta = TrackAlbumMeta(
                    albumKey = "spotify:$albumKey",
                    albumName = album.name,
                    releaseDate = album.releaseDate,
                    artworkUrl = art
                )

                if (art != null) {
                    val rel = album.releaseDate?.trim().orEmpty()
                    if (rel.isNotEmpty()) {
                        byArtistArtKey.putIfAbsent(artistArtKey(artistId, art, rel), meta)
                    }
                    byArtistArtKey.putIfAbsent(artistArtKey(artistId, art, ""), meta)
                }

                if (seenAlbumIds.add(album.id)) {
                    val albumTracks = runCatching {
                        apiService.getAlbumTracks("$baseUrl/api/tracks/album/${album.id}")
                    }.getOrDefault(emptyList())

                    for (t in albumTracks) {
                        if (t.spotifyId.isNotBlank()) {
                            bySpotifyId[t.spotifyId] = meta
                        }
                    }
                }
            }
        }

        return FallbackAlbumLookup(bySpotifyId, byArtistArtKey)
    }

    private fun resolveUploadSourceFile(song: Song): UploadSource? {
        if (song.path.isNotBlank()) {
            val direct = File(song.path)
            if (direct.exists() && direct.canRead() && direct.length() > 0L) {
                return UploadSource(file = direct, isTemporary = false)
            }
        }

        val uri = runCatching { song.contentUriString.toUri() }.getOrNull() ?: return null
        val ext = extensionForMime(song.mimeType ?: "audio/mpeg")
        val safeTitle = sanitizeFileName(song.title.ifBlank { "vibes_upload" })
        val tempFile = File.createTempFile("${safeTitle}_", ".$ext", context.cacheDir)

        return try {
            context.contentResolver.openInputStream(uri)?.use { input ->
                tempFile.outputStream().use { output ->
                    input.copyTo(output, bufferSize = 32 * 1024)
                }
            } ?: run {
                tempFile.delete()
                return null
            }
            if (tempFile.length() == 0L) {
                tempFile.delete()
                null
            } else {
                UploadSource(file = tempFile, isTemporary = true)
            }
        } catch (e: Exception) {
            tempFile.delete()
            null
        }
    }

    private fun VibesTrackDto.toVibesSongEntity(localSongId: Long?): VibesSongEntity {
        val artistNames = artists.orEmpty().map { it.name.trim() }.filter { it.isNotEmpty() }
        val resolvedAlbum = album?.name?.takeIf { it.isNotBlank() } ?: "Vibes Singles"
        val resolvedYear = parseYear(album?.releaseDate ?: releaseDate)
        val resolvedArtwork = album?.images?.firstOrNull()?.url?.takeIf { it.isNotBlank() }
            ?: images?.firstOrNull()?.url
        return VibesSongEntity(
            spotifyId = spotifyId,
            title = name,
            artist = artistNames.joinToString(", ").ifBlank { "Unknown Artist" },
            album = resolvedAlbum,
            durationMs = durationMs,
            trackNumber = trackNumber,
            discNumber = discNumber,
            year = resolvedYear,
            genre = artists?.firstOrNull()?.genres?.firstOrNull(),
            artworkUrl = resolvedArtwork,
            localSongId = localSongId
        )
    }

    private fun VibesArtistDto.bestImageUrl(): String? =
        images?.firstOrNull()?.url

    private fun parseYear(releaseDate: String?): Int =
        releaseDate?.take(4)?.toIntOrNull() ?: 0

    private fun albumLookupKey(title: String, artist: String): String =
        "${title.trim().lowercase()}::${artist.trim().lowercase()}"

    private fun artistArtKey(artistId: Long, artUrl: String, releaseDate: String): String =
        "$artistId|${artUrl.trim()}|${releaseDate.trim()}"

    private fun sanitizeFileName(raw: String): String =
        raw.replace(Regex("""[\\/:*?"<>|]+"""), "_").trim().ifBlank { "track" }

    private fun extensionForMime(mimeType: String): String = when (mimeType.lowercase()) {
        "audio/flac", "audio/x-flac" -> "flac"
        "audio/wav", "audio/x-wav", "audio/vnd.wave" -> "wav"
        "audio/ogg", "application/ogg" -> "ogg"
        else -> "mp3"
    }

    private fun syntheticTrackId(spotifyId: String): Long =
        -((fnv1a64("track:$spotifyId") and 0x3FFF_FFFF_FFFF_FFFFL) + VIBES_TRACK_ID_OFFSET)

    private fun syntheticAlbumId(key: String): Long =
        -((fnv1a64("album:$key") and 0x3FFF_FFFF_FFFF_FFFFL) + VIBES_ALBUM_ID_OFFSET)

    private fun syntheticArtistId(key: String): Long =
        -((fnv1a64("artist:${key.trim().lowercase()}") and 0x3FFF_FFFF_FFFF_FFFFL) + VIBES_ARTIST_ID_OFFSET)

    private fun fnv1a64(input: String): Long {
        var hash = -3750763034362895579L
        for (byte in input.toByteArray()) {
            hash = hash xor (byte.toLong() and 0xFFL)
            hash *= 1099511628211L
        }
        return hash and 0x7FFF_FFFF_FFFF_FFFFL
    }

    private data class UploadSource(val file: File, val isTemporary: Boolean)

    private data class DownloadedArtwork(val bytes: ByteArray, val mimeType: String)

    private data class PublishedMediaInfo(
        val id: Long,
        val filePath: String?,
        val albumId: Long?,
        val dateModifiedMs: Long
    )

    private sealed interface MetadataLookupResult {
        data class Matched(val track: VibesTrackDto) : MetadataLookupResult
        data object NoMatch : MetadataLookupResult
        data object TransientError : MetadataLookupResult
    }

    private sealed interface LocalResolveResult {
        data class Matched(val song: SongEntity, val track: VibesTrackDto) : LocalResolveResult
        data class Unresolved(val song: SongEntity) : LocalResolveResult
        data class Transient(val song: SongEntity) : LocalResolveResult
    }

    private data class FallbackAlbumLookup(
        val bySpotifyId: Map<String, TrackAlbumMeta>,
        val byArtistArtKey: Map<String, TrackAlbumMeta>
    )

    private data class TrackAlbumMeta(
        val albumKey: String?,
        val albumName: String,
        val releaseDate: String?,
        val artworkUrl: String?
    )

    private data class MutableAlbumAccumulator(
        val id: Long,
        val title: String,
        val artistName: String,
        val artistId: Long,
        val albumArtist: String?,
        var artworkUrl: String?,
        val year: Int,
        val dateAdded: Long,
        val baseSongCount: Int = 0,
        var songCount: Int = 0
    )

    private data class MutableArtistAccumulator(
        val id: Long,
        val name: String,
        var imageUrl: String?,
        val customImageUri: String?,
        val baseSongIds: Set<Long> = emptySet(),
        val songIds: MutableSet<Long> = mutableSetOf()
    )
}
