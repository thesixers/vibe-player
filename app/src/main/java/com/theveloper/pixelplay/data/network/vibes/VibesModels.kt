package com.theveloper.pixelplay.data.network.vibes

import com.google.gson.annotations.SerializedName

data class VibesImageDto(
    val url: String = "",
    val height: Int? = null,
    val width: Int? = null
)

data class VibesArtistDto(
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String? = null,
    val name: String = "",
    val images: List<VibesImageDto>? = null,
    val genres: List<String>? = null
)

data class VibesTrackDto(
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String = "",
    val name: String = "",
    @SerializedName("duration_ms")
    val durationMs: Long = 0L,
    val explicit: Boolean = false,
    val popularity: Int = 0,
    @SerializedName("track_number")
    val trackNumber: Int = 0,
    @SerializedName("disc_number")
    val discNumber: Int? = null,
    @SerializedName("release_date")
    val releaseDate: String? = null,
    val images: List<VibesImageDto>? = null,
    val artists: List<VibesArtistDto>? = null
)

data class VibesPaginationDto(
    val page: Int = 1,
    val limit: Int = 20,
    val totalCount: Int = 0,
    val totalPages: Int = 1
)

data class VibesTracksPageResponse(
    val data: List<VibesTrackDto> = emptyList(),
    val metadata: VibesPaginationDto = VibesPaginationDto()
)

data class VibesCheckBackupResponse(
    val isUploaded: Boolean = false
)

data class VibesAlbumDto(
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String? = null,
    val name: String = "",
    @SerializedName("total_tracks")
    val totalTracks: Int? = null,
    @SerializedName("release_date")
    val releaseDate: String? = null,
    val images: List<VibesImageDto>? = null,
    val type: String? = null
)

data class VibesUploadResponse(
    val message: String? = null
)
