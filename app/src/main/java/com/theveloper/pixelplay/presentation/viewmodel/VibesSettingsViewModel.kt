package com.theveloper.pixelplay.presentation.viewmodel

import android.content.Context
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import androidx.work.WorkManager
import com.theveloper.pixelplay.data.preferences.UserPreferencesRepository
import com.theveloper.pixelplay.data.vibes.VibesRepository
import com.theveloper.pixelplay.data.vibes.VibesSyncState
import com.theveloper.pixelplay.data.worker.VibesBackupWorker
import dagger.hilt.android.lifecycle.HiltViewModel
import dagger.hilt.android.qualifiers.ApplicationContext
import javax.inject.Inject
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch

@HiltViewModel
class VibesSettingsViewModel @Inject constructor(
    @ApplicationContext private val context: Context,
    private val vibesRepository: VibesRepository,
    private val userPreferencesRepository: UserPreferencesRepository,
) : ViewModel() {

    private val _serverUrlInput = MutableStateFlow(VibesRepository.DEFAULT_BASE_URL)
    val serverUrlInput: StateFlow<String> = _serverUrlInput.asStateFlow()

    val savedServerUrl: StateFlow<String> = userPreferencesRepository.vibesServerUrlFlow
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5_000L),
            initialValue = VibesRepository.DEFAULT_BASE_URL
        )

    val autoBackupEnabled: StateFlow<Boolean> = userPreferencesRepository.vibesAutoBackupFlow
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5_000L),
            initialValue = false
        )

    val lastSyncTime: StateFlow<Long> = userPreferencesRepository.vibesLastSyncTimeFlow
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5_000L),
            initialValue = 0L
        )

    val syncedSongCount: StateFlow<Int> = vibesRepository.syncedSongCount
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5_000L),
            initialValue = 0
        )

    val backedUpLocalCount: StateFlow<Int> = vibesRepository.backedUpLocalSongIds
        .map { it.size }
        .stateIn(
            scope = viewModelScope,
            started = SharingStarted.WhileSubscribed(5_000L),
            initialValue = 0
        )

    val syncState: StateFlow<VibesSyncState> = vibesRepository.syncState

    private val _toastEvents = MutableSharedFlow<String>()
    val toastEvents: SharedFlow<String> = _toastEvents.asSharedFlow()

    init {
        viewModelScope.launch {
            val storedUrl = userPreferencesRepository.vibesServerUrlFlow.first()
            _serverUrlInput.value = storedUrl.ifBlank { VibesRepository.DEFAULT_BASE_URL }
        }
    }

    fun onServerUrlChange(newUrl: String) {
        _serverUrlInput.value = newUrl
    }

    fun saveServerUrl() {
        viewModelScope.launch {
            val normalized = persistNormalizedUrl(_serverUrlInput.value)
            _serverUrlInput.value = normalized
            _toastEvents.emit("Vibes server URL saved")
        }
    }

    fun resetServerUrl() {
        viewModelScope.launch {
            userPreferencesRepository.setVibesServerUrl(VibesRepository.DEFAULT_BASE_URL)
            _serverUrlInput.value = VibesRepository.DEFAULT_BASE_URL
            _toastEvents.emit("Reset to default Vibes server")
        }
    }

    fun syncVibesLibrary() {
        viewModelScope.launch {
            val normalized = persistNormalizedUrl(_serverUrlInput.value)
            _serverUrlInput.value = normalized
            vibesRepository.syncLibrary().fold(
                onSuccess = { count ->
                    _toastEvents.emit("Synced $count tracks from Vibes")
                },
                onFailure = { error ->
                    _toastEvents.emit(error.localizedMessage ?: "Failed to sync Vibes library")
                }
            )
        }
    }

    fun backupAllLocalSongs() {
        viewModelScope.launch {
            val normalized = persistNormalizedUrl(_serverUrlInput.value)
            _serverUrlInput.value = normalized
            vibesRepository.backupAllLocalSongs().fold(
                onSuccess = { summary ->
                    val message = buildString {
                        append("Uploaded ${summary.uploadedCount}")
                        if (summary.alreadyBackedUpCount > 0) {
                            append(", ${summary.alreadyBackedUpCount} already backed up")
                        }
                        if (summary.failedCount > 0) {
                            append(", ${summary.failedCount} failed")
                        }
                    }
                    _toastEvents.emit(message)
                },
                onFailure = { error ->
                    _toastEvents.emit(error.localizedMessage ?: "Failed to back up songs")
                }
            )
        }
    }

    fun setAutoBackupEnabled(enabled: Boolean) {
        viewModelScope.launch {
            userPreferencesRepository.setVibesAutoBackup(enabled)
            val workManager = WorkManager.getInstance(context)
            if (enabled) {
                VibesBackupWorker.enqueue(workManager, force = false)
                _toastEvents.emit("Auto-backup enabled")
            } else {
                workManager.cancelUniqueWork(VibesBackupWorker.UNIQUE_WORK_NAME)
                _toastEvents.emit("Auto-backup disabled")
            }
        }
    }

    private suspend fun persistNormalizedUrl(rawInput: String): String {
        val trimmed = rawInput.trim().trimEnd('/')
        val effective = trimmed.ifBlank { VibesRepository.DEFAULT_BASE_URL }
        val normalized = if (effective.startsWith("http://") || effective.startsWith("https://")) {
            effective
        } else {
            "https://$effective"
        }
        userPreferencesRepository.setVibesServerUrl(normalized)
        return normalized
    }
}
