package com.theveloper.pixelplay.data.vibes

import android.content.ContentValues
import android.content.Context
import android.net.Uri
import android.os.Environment
import android.provider.MediaStore
import androidx.core.net.toUri
import androidx.work.WorkManager
import com.google.gson.Gson
import com.theveloper.pixelplay.data.database.AlbumEntity
import com.theveloper.pixelplay.data.database.ArtistEntity
import com.theveloper.pixelplay.data.database.MusicDao
import com.theveloper.pixelplay.data.database.SongArtistCrossRef
import com.theveloper.pixelplay.data.database.SongEntity
import com.theveloper.pixelplay.data.database.SourceType
import com.theveloper.pixelplay.data.database.VibesDao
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
import dagger.hilt.android.qualifiers.ApplicationContext
import java.io.File
import java.io.IOException
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import javax.inject.Singleton
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.asRequestBody
import okhttp3.RequestBody.Companion.toRequestBody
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
    private val musicDao: MusicDao,
    private val userPreferencesRepository: UserPreferencesRepository,
    private val gson: Gson,
    okHttpClient: OkHttpClient
) {

    companion object {
        const val DEFAULT_BASE_URL = "https://vibesapi.hkai.site"
        private const val PAGE_LIMIT = 50
        private const val VIBES_TRACK_ID_OFFSET = 1_000_000L
        private const val VIBES_ALBUM_ID_OFFSET = 100_000_000L
        private const val VIBES_ARTIST_ID_OFFSET = 200_000_000L
        private const val DOWNLOAD_SUBFOLDER = "Vibes"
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

            val albumInfoBySpotifyId = fetchAlbumLookup(baseUrl)

            val existingLocalMatches = vibesDao.getAllSongsOnce()
                .associateBy { it.spotifyId }

            val now = System.currentTimeMillis()
            val vibesEntities = mutableListOf<VibesSongEntity>()
            val unifiedSongs = mutableListOf<SongEntity>()
            val albumBuilders = linkedMapOf<Long, MutableAlbumAccumulator>()
            val artistBuilders = linkedMapOf<Long, MutableArtistAccumulator>()
            val crossRefs = mutableListOf<SongArtistCrossRef>()

            allTracks.distinctBy { it.spotifyId }.forEach { track ->
                if (track.spotifyId.isBlank()) return@forEach

                val albumMeta = albumInfoBySpotifyId[track.spotifyId]
                val artistsList = track.artists.orEmpty()
                val primaryArtistName = artistsList.firstOrNull()?.name?.ifBlank { null } ?: "Unknown Artist"
                val combinedArtistName = artistsList
                    .map { it.name.trim() }
                    .filter { it.isNotEmpty() }
                    .joinToString(", ")
                    .ifBlank { primaryArtistName }

                val albumTitle = albumMeta?.albumName?.ifBlank { null } ?: "Vibes Singles"
                val albumYear = parseYear(albumMeta?.releaseDate ?: track.releaseDate)
                val artworkUrl = track.images?.firstOrNull()?.url
                    ?: albumMeta?.artworkUrl
                    ?: artistsList.firstOrNull()?.images?.firstOrNull()?.url

                val songId = syntheticTrackId(track.spotifyId)
                val albumKey = "${albumTitle.lowercase()}::${primaryArtistName.lowercase()}"
                val albumId = syntheticAlbumId(albumKey)

                val artistRefs = mutableListOf<ArtistRef>()
                if (artistsList.isEmpty()) {
                    val artistId = syntheticArtistId(primaryArtistName)
                    artistRefs += ArtistRef(id = artistId, name = primaryArtistName, isPrimary = true)
                    val acc = artistBuilders.getOrPut(artistId) {
                        MutableArtistAccumulator(id = artistId, name = primaryArtistName, imageUrl = null)
                    }
                    acc.songIds += songId
                    crossRefs += SongArtistCrossRef(songId = songId, artistId = artistId, isPrimary = true)
                } else {
                    artistsList.forEachIndexed { index, artistDto ->
                        val cleanName = artistDto.name.trim().ifBlank { "Unknown Artist" }
                        val artistId = syntheticArtistId(artistDto.spotifyId ?: cleanName)
                        val isPrimary = index == 0
                        artistRefs += ArtistRef(id = artistId, name = cleanName, isPrimary = isPrimary)
                        val acc = artistBuilders.getOrPut(artistId) {
                            MutableArtistAccumulator(
                                id = artistId,
                                name = cleanName,
                                imageUrl = artistDto.bestImageUrl()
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
                        title = albumTitle,
                        artistName = primaryArtistName,
                        artistId = primaryArtistId,
                        artworkUrl = artworkUrl,
                        year = albumYear,
                        dateAdded = now
                    )
                }
                if (albumAcc.artworkUrl.isNullOrBlank() && !artworkUrl.isNullOrBlank()) {
                    albumAcc.artworkUrl = artworkUrl
                }
                albumAcc.songCount += 1

                val genre = artistsList.firstOrNull()?.genres?.firstOrNull()
                val existing = existingLocalMatches[track.spotifyId]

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
                    localSongId = existing?.localSongId,
                    dateAdded = existing?.dateAdded ?: now
                )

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
                    sourceType = SourceType.VIBES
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
                    songCount = it.songCount,
                    dateAdded = it.dateAdded,
                    year = it.year,
                    albumArtist = it.artistName
                )
            }

            val artistEntities = artistBuilders.values.map {
                ArtistEntity(
                    id = it.id,
                    name = it.name,
                    trackCount = it.songIds.size,
                    imageUrl = it.imageUrl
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
                    statusMessage = "Synced ${unifiedSongs.size} songs from Vibes",
                    processedCount = unifiedSongs.size,
                    totalCount = unifiedSongs.size,
                    lastError = null
                )
            }
            Result.success(unifiedSongs.size)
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

        try {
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
                val safeTitle = sanitizeFileName(song.title.ifBlank { spotifyId })
                val displayName = "$safeTitle.$extension"

                val resolver = context.contentResolver
                val values = ContentValues().apply {
                    put(MediaStore.Audio.Media.DISPLAY_NAME, displayName)
                    put(MediaStore.Audio.Media.MIME_TYPE, mimeType)
                    put(MediaStore.Audio.Media.TITLE, song.title)
                    put(MediaStore.Audio.Media.ARTIST, song.displayArtist)
                    put(MediaStore.Audio.Media.ALBUM, song.album)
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
                    body.byteStream().use { input ->
                        input.copyTo(output, bufferSize = 32 * 1024)
                    }
                } ?: throw IOException("Failed to open MediaStore output stream")

                val publishValues = ContentValues().apply {
                    put(MediaStore.Audio.Media.IS_PENDING, 0)
                }
                resolver.update(targetUri, publishValues, null, null)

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
            val trackMetadata = resolveSpotifyMetadata(baseUrl, song)
                ?: throw IOException("No metadata match found for \"${song.title}\"")

            val check = apiService.checkBackup("$baseUrl/api/tracks/checkbackup/${Uri.encode(trackMetadata.spotifyId)}")
            if (check.isUploaded) {
                vibesDao.upsertSong(trackMetadata.toVibesSongEntity(localSongId = localId))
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
            val alreadyLinkedIds = vibesDao.getBackedUpLocalSongIdsOnce().toSet()
            val localSummaries = musicDao.getAllLocalSongSummaries()
                .filter { it.id !in alreadyLinkedIds }

            val total = localSummaries.size
            if (total == 0) {
                _syncState.update {
                    it.copy(
                        isBackingUp = false,
                        statusMessage = "All local songs are already backed up",
                        processedCount = 0,
                        totalCount = 0
                    )
                }
                return@withContext Result.success(VibesBackupSummary(0, 0, 0))
            }

            var uploaded = 0
            var skipped = 0
            var failed = 0

            localSummaries.forEachIndexed { index, summary ->
                _syncState.update {
                    it.copy(
                        statusMessage = "Backing up ${summary.title} (${index + 1}/$total)",
                        processedCount = index + 1,
                        totalCount = total
                    )
                }

                val entity = musicDao.getSongByIdOnce(summary.id)
                if (entity == null || entity.sourceType != SourceType.LOCAL) {
                    return@forEachIndexed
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

    private suspend fun resolveSpotifyMetadata(baseUrl: String, song: Song): VibesTrackDto? {
        val queries = buildList {
            val combined = listOf(song.title, song.displayArtist)
                .filter { it.isNotBlank() && !it.equals("Unknown Artist", ignoreCase = true) }
                .joinToString(" ")
                .trim()
            if (combined.isNotBlank()) add(combined)
            if (song.title.isNotBlank() && song.title.trim() != combined) add(song.title.trim())
        }

        for (q in queries) {
            val resp = apiService.searchMetadata(
                url = "$baseUrl/api/tracks/metadata",
                title = q
            )
            if (resp.isSuccessful) {
                val body = resp.body()
                if (body != null && body.spotifyId.isNotBlank()) {
                    return body
                }
            }
        }
        return null
    }

    private suspend fun fetchAlbumLookup(baseUrl: String): Map<String, TrackAlbumMeta> {
        val result = mutableMapOf<String, TrackAlbumMeta>()
        runCatching {
            val artists = apiService.getArtists("$baseUrl/api/tracks/artists")
            val seenAlbumIds = mutableSetOf<Long>()
            for (artist in artists) {
                if (artist.id <= 0L) continue
                val albums = runCatching {
                    apiService.getArtistAlbums("$baseUrl/api/tracks/artist/${artist.id}/albums")
                }.getOrDefault(emptyList())

                for (album in albums) {
                    if (album.id <= 0L || !seenAlbumIds.add(album.id)) continue
                    val albumTracks = runCatching {
                        apiService.getAlbumTracks("$baseUrl/api/tracks/album/${album.id}")
                    }.getOrDefault(emptyList())

                    val art = album.images?.firstOrNull()?.url
                    for (t in albumTracks) {
                        if (t.spotifyId.isNotBlank()) {
                            result[t.spotifyId] = TrackAlbumMeta(
                                albumName = album.name,
                                releaseDate = album.releaseDate,
                                artworkUrl = art
                            )
                        }
                    }
                }
            }
        }
        return result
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
        return VibesSongEntity(
            spotifyId = spotifyId,
            title = name,
            artist = artistNames.joinToString(", ").ifBlank { "Unknown Artist" },
            album = "Vibes Library",
            durationMs = durationMs,
            trackNumber = trackNumber,
            discNumber = discNumber,
            year = parseYear(releaseDate),
            genre = artists?.firstOrNull()?.genres?.firstOrNull(),
            artworkUrl = images?.firstOrNull()?.url,
            localSongId = localSongId
        )
    }

    private fun VibesArtistDto.bestImageUrl(): String? =
        images?.firstOrNull()?.url

    private fun parseYear(releaseDate: String?): Int =
        releaseDate?.take(4)?.toIntOrNull() ?: 0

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

    private data class TrackAlbumMeta(
        val albumName: String,
        val releaseDate: String?,
        val artworkUrl: String?
    )

    private data class MutableAlbumAccumulator(
        val id: Long,
        val title: String,
        val artistName: String,
        val artistId: Long,
        var artworkUrl: String?,
        val year: Int,
        val dateAdded: Long,
        var songCount: Int = 0
    )

    private data class MutableArtistAccumulator(
        val id: Long,
        val name: String,
        var imageUrl: String?,
        val songIds: MutableSet<Long> = mutableSetOf()
    )
}
