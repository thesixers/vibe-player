package com.theveloper.pixelplay.data.network.vibes

import okhttp3.MultipartBody
import okhttp3.RequestBody
import retrofit2.Response
import retrofit2.http.GET
import retrofit2.http.Multipart
import retrofit2.http.POST
import retrofit2.http.Part
import retrofit2.http.Query
import retrofit2.http.Url

interface VibesApiService {

    @GET
    suspend fun getTracks(
        @Url url: String,
        @Query("page") page: Int,
        @Query("limit") limit: Int
    ): VibesTracksPageResponse

    @GET
    suspend fun searchMetadata(
        @Url url: String,
        @Query("title") title: String
    ): Response<VibesTrackDto>

    @GET
    suspend fun checkBackup(
        @Url url: String
    ): VibesCheckBackupResponse

    @Multipart
    @POST
    suspend fun uploadTrack(
        @Url url: String,
        @Part file: MultipartBody.Part,
        @Part("metadata") metadata: RequestBody
    ): Response<VibesUploadResponse>

    @GET
    suspend fun getArtists(
        @Url url: String
    ): List<VibesArtistDto>

    @GET
    suspend fun getArtistAlbums(
        @Url url: String
    ): List<VibesAlbumDto>

    @GET
    suspend fun getAlbumTracks(
        @Url url: String
    ): List<VibesTrackDto>
}
