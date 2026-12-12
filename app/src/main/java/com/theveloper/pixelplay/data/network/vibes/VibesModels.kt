package com.theveloper.pixelplay.data.network.vibes

import com.google.gson.annotations.SerializedName

data class VibesImageDto(
    @SerializedName("url")
    val url: String = "",
    @SerializedName("height")
    val height: Int? = null,
    @SerializedName("width")
    val width: Int? = null
)

data class VibesArtistDto(
    @SerializedName("id")
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String? = null,
    @SerializedName("name")
    val name: String = "",
    @SerializedName("images")
    val images: List<VibesImageDto>? = null,
    @SerializedName("genres")
    val genres: List<String>? = null
)

data class VibesTrackDto(
    @SerializedName("id")
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String = "",
    @SerializedName("name")
    val name: String = "",
    @SerializedName("duration_ms")
    val durationMs: Long = 0L,
    @SerializedName("explicit")
    val explicit: Boolean = false,
    @SerializedName("popularity")
    val popularity: Int = 0,
    @SerializedName("track_number")
    val trackNumber: Int = 0,
    @SerializedName("disc_number")
    val discNumber: Int? = null,
    @SerializedName("release_date")
    val releaseDate: String? = null,
    @SerializedName("images")
    val images: List<VibesImageDto>? = null,
    @SerializedName("artists")
    val artists: List<VibesArtistDto>? = null,
    @SerializedName("album")
    val album: VibesAlbumDto? = null
)

data class VibesPaginationDto(
    @SerializedName("page")
    val page: Int = 1,
    @SerializedName("limit")
    val limit: Int = 20,
    @SerializedName("totalCount")
    val totalCount: Int = 0,
    @SerializedName("totalPages")
    val totalPages: Int = 1
)

data class VibesTracksPageResponse(
    @SerializedName("data")
    val data: List<VibesTrackDto> = emptyList(),
    @SerializedName("metadata")
    val metadata: VibesPaginationDto = VibesPaginationDto()
)

data class VibesCheckBackupResponse(
    @SerializedName("isUploaded")
    val isUploaded: Boolean = false
)

data class VibesAlbumDto(
    @SerializedName("id")
    val id: Long = 0L,
    @SerializedName("spotify_id")
    val spotifyId: String? = null,
    @SerializedName("name")
    val name: String = "",
    @SerializedName("total_tracks")
    val totalTracks: Int? = null,
    @SerializedName("release_date")
    val releaseDate: String? = null,
    @SerializedName("images")
    val images: List<VibesImageDto>? = null,
    @SerializedName("type")
    val type: String? = null
)

data class VibesUploadResponse(
    @SerializedName("message")
    val message: String? = null
)
