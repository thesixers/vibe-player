package com.theveloper.pixelplay.data.worker

import android.content.Context
import androidx.hilt.work.HiltWorker
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import com.theveloper.pixelplay.data.preferences.UserPreferencesRepository
import com.theveloper.pixelplay.data.vibes.VibesRepository
import dagger.assisted.Assisted
import dagger.assisted.AssistedInject
import kotlinx.coroutines.flow.first
import timber.log.Timber

@HiltWorker
class VibesBackupWorker @AssistedInject constructor(
    @Assisted context: Context,
    @Assisted params: WorkerParameters,
    private val vibesRepository: VibesRepository,
    private val userPreferencesRepository: UserPreferencesRepository
) : CoroutineWorker(context, params) {

    override suspend fun doWork(): Result {
        val force = inputData.getBoolean(INPUT_FORCE, false)
        val autoBackupEnabled = userPreferencesRepository.vibesAutoBackupFlow.first()
        if (!force && !autoBackupEnabled) {
            return Result.success()
        }

        return vibesRepository.backupAllLocalSongs().fold(
            onSuccess = {
                Result.success()
            },
            onFailure = { error ->
                Timber.w(error, "VibesBackupWorker failed")
                if (runAttemptCount < 2) Result.retry() else Result.failure()
            }
        )
    }

    companion object {
        const val UNIQUE_WORK_NAME = "vibes_backup_work"
        const val INPUT_FORCE = "force_backup"

        fun enqueue(workManager: WorkManager, force: Boolean = false) {
            val constraints = Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build()

            val request = OneTimeWorkRequestBuilder<VibesBackupWorker>()
                .setConstraints(constraints)
                .setInputData(androidx.work.workDataOf(INPUT_FORCE to force))
                .build()

            workManager.enqueueUniqueWork(
                UNIQUE_WORK_NAME,
                if (force) ExistingWorkPolicy.REPLACE else ExistingWorkPolicy.KEEP,
                request
            )
        }
    }
}
