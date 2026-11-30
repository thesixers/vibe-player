# Vibes Player

<p align="center">
  <img src="assets/icon.png" alt="Vibes Player Logo" width="140" />
</p>

<p align="center">
  <strong>Android music player integrated directly with your Vibes media server</strong><br>
  Built with Jetpack Compose, Material Design 3, and Media3 ExoPlayer on top of <a href="https://github.com/PixelPlayerHQ/PixelPlayer">PixelPlayer</a>
</p>

<p align="center">
  <a href="https://github.com/thesixers/vibe-player/actions">
    <img src="https://img.shields.io/badge/Android-11%2B-green?style=for-the-badge&logo=android" alt="Android 11+">
  </a>
  <img src="https://img.shields.io/badge/Kotlin-100%25-purple?style=for-the-badge&logo=kotlin" alt="Kotlin">
  <img src="https://img.shields.io/badge/Application%20ID-com.vibes.player-blue?style=for-the-badge" alt="Application ID">
</p>

---

## ✨ What Vibes Player Adds

Vibes Player strips unused third-party streaming integrations from PixelPlayer and integrates directly with **`vibes-server`** (defaulting to `https://vibesapi.hkai.site`) inside the unified library:

- **Unified Cloud + Local Library** — Synced Vibes tracks, albums, and artists appear natively inside Songs, Albums, Artists, Search, and `All / Online / Offline` filters without a separate cloud tab.
- **Direct Streaming & Offline Downloads** — Stream tracks via `/api/tracks/stream/:spotifyId` or download any Vibes track straight into public `Music/Vibes` via MediaStore (`Download to device`).
- **Two-Way Local Track Backup** — Back up individual songs (`Back up to Vibes` in the song sheet) or batch-upload unbacked local tracks via `/api/tracks/metadata`, `/api/tracks/checkbackup/:spotifyId`, and `/api/tracks/upload`.
- **Background Sync & Auto-Backup** — Configure server URL, trigger manual sync/backup, or toggle WorkManager auto-backup in **Settings → Vibes Sync**.

---

## 🎵 Core Player Features

- **Material Design 3 UI** — Dynamic wallpaper & album-art theming, smooth transitions, customizable corners & nav bar, dark/light modes.
- **Media3 ExoPlayer** — Multi-format playback (MP3, FLAC, AAC, OGG, WAV) with FFmpeg decoder support, gapless playback, custom crossfade transitions, equalizer, and queue management.
- **Library & Discovery** — Full-text FTS search, smart multi-artist delimiter parsing, folder filtering, playlists, Daily Mix, and listening stats.
- **Lyrics & Tag Editing** — Synced LRC lyrics via LRCLIB, in-app lyrics editor, Deezer artist artwork lookup, and TagLib metadata editing.
- **Casting & Widgets** — Chromecast support, Glance home screen widgets, and Quick Settings tiles.

---

## 🛠️ Tech Stack

| Category | Technology |
|----------|------------|
| **Language** | [Kotlin](https://kotlinlang.org/) |
| **UI Framework** | [Jetpack Compose](https://developer.android.com/jetpack/compose) + Material 3 |
| **Audio Engine** | [Media3 ExoPlayer](https://developer.android.com/guide/topics/media/media3) + FFmpeg |
| **Architecture** | MVVM with StateFlow / SharedFlow |
| **DI** | [Hilt](https://dagger.dev/hilt/) |
| **Database** | [Room](https://developer.android.com/training/data-storage/room) (schema v43) |
| **Networking** | [Retrofit](https://square.github.io/retrofit/) + OkHttp + Gson |
| **Image Loading** | [Coil](https://coil-kt.github.io/coil/) |
| **Background Tasks** | WorkManager |
| **Metadata** | [TagLib](https://github.com/nicholaus/taglib-android) |
| **Widgets** | [Glance](https://developer.android.com/jetpack/compose/glance) |

---

## 📱 Requirements & Building

- **Android 11** (API 30) or higher
- **JDK 21** + **Android SDK 37**

1. **Clone the repository**
   ```sh
   git clone https://github.com/thesixers/vibe-player.git
   ```
2. **Build locally or via GitHub Actions**
   - Locally: `./gradlew :app:assembleRelease` or open in Android Studio.
   - Cloud builds: pushes to `main` automatically run `Build Phone APK (Release)` and `Build Phone APK (Debug)` in `.github/workflows/`.

---

## 📂 Project Structure

```text
app/src/main/java/com/theveloper/pixelplay/
├── data/
│   ├── database/       # Room entities, DAOs, VibesSongEntity, migrations
│   ├── model/          # Domain models (Song, Album, Artist, etc.)
│   ├── network/        # API services (VibesApiService, LRCLIB, Deezer)
│   ├── preferences/    # DataStore preferences (Vibes URL, sync & backup state)
│   ├── repository/     # Unified MusicRepository, Lyrics, ArtistImage
│   ├── service/        # MusicService, DualPlayerEngine, Cast HTTP server
│   ├── vibes/          # VibesRepository (sync, stream, download, upload/backup)
│   └── worker/         # SyncWorker & VibesBackupWorker
├── di/                 # Hilt dependency injection modules
├── presentation/       # Compose UI, VibesSettingsScreen, navigation, ViewModels
├── ui/                 # Glance widgets & Material 3 theming
└── utils/              # Extensions and utilities
```

---

## 🙏 Credits & Upstream Attribution

**Vibes Player** is built upon **[PixelPlayer](https://github.com/PixelPlayerHQ/PixelPlayer)**, created by **Theo Vilardo (`theovilardo`)** and the [PixelPlayer contributors](THIRD_PARTY_NOTICES.md#contributors). All credit for the original PixelPlayer player architecture, UI/UX, audio engine, and design system belongs to Theo Vilardo and the upstream contributors.

---

## 📄 License

This project retains the original upstream licensing:

- **Proprietary License** — see [LICENSE](LICENSE) for details (`Copyright (c) 2026 Theo Vilardo`).
- **MIT License (Third-Party Notices)** — portions contributed before 2026-05-12 remain available under the MIT License; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
