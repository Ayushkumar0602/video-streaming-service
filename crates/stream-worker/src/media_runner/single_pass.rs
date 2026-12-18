//! Single-pass local transcode + packaging pipeline stages.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use stream_core::{
    built_in_profiles, resolve_effective_packaging_layout, AbrProfile, CoreError, CoreResult,
    DistributedJobKind, PackageRequest, ProgressSink, StorageKeys, TranscodeArtifacts,
    TranscodeRequest, WorkerCompletionReport, WorkerJobManifest,
};
use stream_media::{
    can_remux_compatible_rung_with_constraints, max_fps_exceeds_cap, AbrLadderPlanner,
    FfprobeInspector,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::control_client::WorkerActiveState;

use super::heartbeat::{
    is_terminal_progress_err, sanitize_extension, RunnerFailure, RunnerHeartbeatGuard,
};
use super::uploader::{
    ArtifactUploadItem, StreamArtifactUploader, StreamUploaderConfig, UploadPhase,
    UploadProgressTracker,
};
use super::MediaPipelineRunner;

impl MediaPipelineRunner {
    pub(super) async fn run_manifest_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        let job_kind = manifest
            .parsed_job_kind()
            .map_err(RunnerFailure::plain)?;
        match job_kind {
            DistributedJobKind::Chunk => {
                return self
                    .run_chunk_pipeline(manifest, cancel, heartbeat, staging_dir, upload_started)
                    .await;
            }
            DistributedJobKind::Stitch => {
                return self
                    .run_stitch_pipeline(manifest, cancel, heartbeat, staging_dir, upload_started)
                    .await;
            }
            DistributedJobKind::Full | DistributedJobKind::Split => {}
        }

        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let unknown_source_floor = self.config.min_free_staging_bytes / 4;
        let est_source_bytes = self
            .transfer
            .source_size(manifest)
            .await
            .unwrap_or(unknown_source_floor);
        self.check_staging_headroom_async(
            est_source_bytes,
            &format!("source '{}'", manifest.source_key),
        )
        .await?;

        let input_ext = sanitize_extension(&manifest.source_ext);
        let input_path = staging_dir.join(format!("input.{input_ext}"));
        let input_path_cleanup = input_path.clone();
        let mut stage_timings_ms = HashMap::new();

        // Stage 1: Download / hardlink source media
        let download_started = std::time::Instant::now();
        self.stage_source_with_progress(manifest, &input_path, cancel)
            .await
            .map_err(RunnerFailure::plain)?;
        let dl_ms = u64::try_from(download_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("download".to_string(), dl_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "download", dl_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Stage 2: Probe
        let _ = self
            .control
            .report_progress(&manifest.job_id, 12, "probing")
            .await;
        let probe_started = std::time::Instant::now();
        let probe = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.inspector.probe_with_cancel(&input_path, cancel.clone()) => res.map_err(RunnerFailure::plain)?,
        };
        let probe_ms = u64::try_from(probe_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("probe".to_string(), probe_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "probe", probe_ms)
            .await;

        if let Some(max_duration_secs) = manifest.max_video_duration_secs {
            if probe.duration_secs.is_finite() && probe.duration_secs > max_duration_secs as f64 {
                return Err(RunnerFailure::plain(CoreError::QuotaExceeded(format!(
                    "video duration {:.2}s exceeds tenant quota max_video_duration_secs ({max_duration_secs}s)",
                    probe.duration_secs
                ))));
            }
        }
        if let Some(max_source_pixels) = manifest.max_source_pixels {
            let display_pixels =
                u64::from(probe.display_width).saturating_mul(u64::from(probe.display_height));
            let raw_pixels = u64::from(probe.width).saturating_mul(u64::from(probe.height));
            let (source_pixels, log_w, log_h) = if display_pixels >= raw_pixels {
                (display_pixels, probe.display_width, probe.display_height)
            } else {
                (raw_pixels, probe.width, probe.height)
            };
            if source_pixels > max_source_pixels {
                return Err(RunnerFailure::plain(CoreError::QuotaExceeded(format!(
                    "source resolution {log_w}x{log_h} ({source_pixels} pixels) exceeds tenant quota max_source_pixels ({max_source_pixels})"
                ))));
            }
        }

        // Stage 3: ABR ladder plan + Transcode
        let effective_transcoder = self.build_effective_transcoder_config(manifest, probe.fps);
        let profiles: Vec<AbrProfile> = if manifest.transcode.profiles.is_empty() {
            built_in_profiles()
                .into_iter()
                .filter(|p| matches!(p.name.as_str(), "360p" | "480p" | "720p" | "1080p"))
                .collect()
        } else {
            manifest.transcode.profiles.clone()
        };
        let plan = AbrLadderPlanner::plan(&probe, &profiles, &effective_transcoder)
            .map_err(RunnerFailure::plain)?;
        let planned_profiles: Vec<AbrProfile> =
            plan.rungs.iter().map(|r| r.profile.clone()).collect();

        let max_fps_blocks_remux = max_fps_exceeds_cap(probe.fps, effective_transcoder.max_fps);
        let remux_candidate = !max_fps_blocks_remux
            && effective_transcoder.remux_if_compatible
            && plan.rungs.len() == 1;
        let remux_only = if remux_candidate {
            let constraints = FfprobeInspector::new()
                .probe_remux_constraints(&input_path, cancel)
                .await;
            can_remux_compatible_rung_with_constraints(
                &probe,
                &plan.rungs[0],
                constraints,
                effective_transcoder.segment_duration_secs,
            )
        } else {
            false
        };
        let should_try_distributed = !remux_only
            && manifest.transcode.distributed_chunking
            && probe.duration_secs.is_finite()
            && probe.duration_secs >= manifest.transcode.distributed_split_min_secs as f64;

        if should_try_distributed
            && self
                .try_run_distributed_split(
                    manifest,
                    &input_path,
                    &probe,
                    &profiles,
                    &effective_transcoder,
                    &mut stage_timings_ms,
                    cancel,
                    heartbeat,
                    staging_dir,
                    upload_started,
                )
                .await?
        {
            return Ok(None);
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 15, "transcoding")
            .await;
        let transcode_dir = staging_dir.join("transcoded");
        let transcode_dir_cleanup = transcode_dir.clone();
        let transcode_started = std::time::Instant::now();
        let transcode_artifacts = self
            .run_transcode_with_progress(
                &manifest.job_id,
                TranscodeRequest {
                    video_id: manifest.video_id.clone(),
                    input_path,
                    output_dir: transcode_dir,
                    probe: probe.clone(),
                    profiles: planned_profiles,
                    accel: effective_transcoder.accel,
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_split_min_duration_secs: effective_transcoder
                        .chunk_split_min_duration_secs,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: effective_transcoder.chunk_max_parallel,
                    remux_if_compatible: effective_transcoder.remux_if_compatible,
                    encode_preset: Some(effective_transcoder.encode_preset.clone()),
                    ffmpeg_threads: effective_transcoder.ffmpeg_threads,
                    max_fps: effective_transcoder.max_fps,
                    encryption: None,
                },
                cancel,
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let tx_ms = u64::try_from(transcode_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("transcode".to_string(), tx_ms);
        let _ = tokio::fs::remove_file(&input_path_cleanup).await;
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "transcode", tx_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Resolve Stage 3 upload keys before spawning the uploader so key-validation errors
        // never abort an active coordinator via Drop without draining workers cleanly.
        let mut uploaded_poster_key = None;
        let mut pre_media_items = Vec::new();
        if let Some(poster) = transcode_artifacts.poster_path.as_deref() {
            if tokio::fs::try_exists(poster).await.unwrap_or(false) {
                let poster_key = StorageKeys::poster_thumbnail(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                uploaded_poster_key = Some(poster_key.clone());
                pre_media_items.push(ArtifactUploadItem {
                    key: poster_key,
                    path: poster.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        if let Some(sprite) = transcode_artifacts.storyboard_sprite_path.as_deref() {
            if tokio::fs::try_exists(sprite).await.unwrap_or(false) {
                let sprite_key = StorageKeys::storyboard_sprite(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                pre_media_items.push(ArtifactUploadItem {
                    key: sprite_key,
                    path: sprite.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut uploaded_storyboard_key = None;
        let mut vtt_playlist_item = None;
        if let Some(vtt) = transcode_artifacts.storyboard_vtt_path.as_deref() {
            if tokio::fs::try_exists(vtt).await.unwrap_or(false) {
                let vtt_key = StorageKeys::storyboard_vtt(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                uploaded_storyboard_key = Some(vtt_key.clone());
                vtt_playlist_item = Some(ArtifactUploadItem {
                    key: vtt_key,
                    path: vtt.to_path_buf(),
                    phase: UploadPhase::Playlist,
                });
            }
        }

        // Retry attempts (`attempt > 1`) MUST clear stale CMAF artifacts strictly BEFORE
        // `*upload_started = true` and before pushing any new artifacts for this attempt.
        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, true)
                .await;
        }

        let manifest_arc = Arc::new(manifest.clone());
        let upload_progress =
            UploadProgressTracker::new(Arc::clone(&self.control), manifest.job_id.clone());
        let mut uploader = StreamArtifactUploader::spawn_with_progress(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            Arc::clone(&manifest_arc),
            StreamUploaderConfig::default(),
            cancel.clone(),
            upload_progress.clone(),
        );

        let pre_submitted_media_count = pre_media_items.len();
        if !pre_media_items.is_empty() {
            *upload_started = true;
            for item in pre_media_items {
                if let Err(err) = uploader.enqueue(item).await {
                    uploader.abort().await;
                    return Err(RunnerFailure::plain(err));
                }
            }
        }

        // Stage 4: Package using pre-derived per-job encryption spec (zero STREAM_MASTER_KEY)
        let _ = self
            .control
            .report_progress(&manifest.job_id, 88, "packaging")
            .await;
        let encryption = match manifest
            .encryption
            .as_ref()
            .map(|spec| spec.to_encryption_spec())
            .transpose()
        {
            Ok(enc) => enc.flatten(),
            Err(err) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        };
        let is_encrypted = encryption.is_some();
        let cmaf_dir = staging_dir.join("cmaf");
        let package_started = std::time::Instant::now();
        let pkg_artifacts = match self
            .packager
            .package(
                PackageRequest {
                    video_id: manifest.video_id.clone(),
                    tracks: transcode_artifacts.tracks.clone(),
                    output_dir: cmaf_dir,
                    manifest_mode: manifest.transcode.manifest_mode,
                    packager: manifest.transcode.packager,
                    packaging_layout: resolve_effective_packaging_layout(
                        manifest.transcode.manifest_mode,
                        manifest.transcode.packaging_layout,
                    ),
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    encryption,
                },
                cancel.clone(),
            )
            .await
        {
            Ok(artifacts) => artifacts,
            Err(err) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        };
        // Eagerly reclaim intermediate transcoded MP4 tracks before Stage 5 uploads to lower peak staging disk usage.
        for track in &transcode_artifacts.tracks {
            let _ = tokio::fs::remove_file(&track.file_path).await;
        }
        let pkg_ms = u64::try_from(package_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("package".to_string(), pkg_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "package", pkg_ms)
            .await;

        match self.check_active_state(manifest, cancel, heartbeat).await {
            Ok(WorkerActiveState::AlreadyReady) => {
                uploader.abort().await;
                return Ok(None);
            }
            Ok(WorkerActiveState::Cancelled) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(CoreError::Cancelled));
            }
            Ok(WorkerActiveState::Active) => {}
            Err(err) => {
                uploader.abort().await;
                return Err(err);
            }
        }

        // Stage 5: Stream remaining CMAF segments, playlists, and root manifests in strict phases
        let upload_started_inst = std::time::Instant::now();
        if let Err(err) = self
            .stream_packaged_artifacts(
                manifest,
                &pkg_artifacts,
                vtt_playlist_item,
                pre_submitted_media_count,
                &upload_progress,
                upload_started,
                uploader,
            )
            .await
        {
            return Err(RunnerFailure::plain(err));
        }
        let up_ms = u64::try_from(upload_started_inst.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("upload".to_string(), up_ms);
        let _ = tokio::fs::remove_dir_all(&transcode_dir_cleanup).await;
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "upload", up_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Stage 6: Stop heartbeat before committing completion to Control Plane
        heartbeat.stop_and_await().await;

        let report = WorkerCompletionReport {
            duration_secs: probe.duration_secs,
            source_width: probe.display_width,
            source_height: probe.display_height,
            has_dash: pkg_artifacts.has_dash,
            encryption_mode: if is_encrypted {
                "aes128".to_string()
            } else {
                "none".to_string()
            },
            storyboard_key: uploaded_storyboard_key,
            poster_key: uploaded_poster_key,
            renditions: pkg_artifacts.renditions,
            stage_timings_ms,
        };

        if let Err(err) = self.control.complete(&manifest.job_id, &report).await {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(None);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(Some(report))
    }

    #[allow(clippy::too_many_arguments)]

    async fn stage_source_with_progress(
        &self,
        manifest: &WorkerJobManifest,
        dest_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
        let stop_progress = CancellationToken::new();
        let control = Arc::clone(&self.control);
        let job_id = manifest.job_id.clone();
        let task_cancel = cancel.clone();
        let task_stop = stop_progress.clone();

        let progress_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    maybe_pct = rx.recv() => match maybe_pct {
                        Some(pct) => {
                            if is_terminal_progress_err(control.report_progress(&job_id, pct, "downloading_source").await) {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = task_stop.cancelled() => {
                        while let Ok(pct) = rx.try_recv() {
                            if task_cancel.is_cancelled()
                                || is_terminal_progress_err(control.report_progress(&job_id, pct, "downloading_source").await)
                            {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        let sink: ProgressSink = Arc::new(move |pct| {
            let _ = tx.send(pct.min(10));
        });

        let res = self
            .transfer
            .download_source(manifest, dest_path, sink, cancel)
            .await;

        stop_progress.cancel();
        let _ = progress_task.await;
        res
    }

    async fn run_transcode_with_progress(
        &self,
        job_id: &str,
        req: TranscodeRequest,
        cancel: &CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
        let stop_progress = CancellationToken::new();
        let last_pct = Arc::new(AtomicU8::new(15));
        let step = self.config.progress_step_pct.max(1);

        let progress_sink: ProgressSink = Arc::new(move |pct| {
            let clamped = pct.min(100);
            let mapped = 15 + ((u16::from(clamped) * 70) / 100) as u8;
            let mut prev = last_pct.load(Ordering::Acquire);
            while mapped >= prev.saturating_add(step) || (clamped == 100 && prev < 85) {
                match last_pct.compare_exchange_weak(
                    prev,
                    mapped,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let _ = tx.send(mapped);
                        break;
                    }
                    Err(actual) => prev = actual,
                }
            }
        });

        let control = Arc::clone(&self.control);
        let owned_job_id = job_id.to_string();
        let task_cancel = cancel.clone();
        let task_stop = stop_progress.clone();

        let progress_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    maybe_pct = rx.recv() => match maybe_pct {
                        Some(pct) => {
                            if is_terminal_progress_err(control.report_progress(&owned_job_id, pct, "transcoding").await) {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = task_stop.cancelled() => {
                        while let Ok(pct) = rx.try_recv() {
                            if task_cancel.is_cancelled()
                                || is_terminal_progress_err(control.report_progress(&owned_job_id, pct, "transcoding").await)
                            {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        let result = self
            .transcoder
            .transcode(req, progress_sink, cancel.clone())
            .await;

        stop_progress.cancel();
        let _ = progress_task.await;
        result
    }

}
