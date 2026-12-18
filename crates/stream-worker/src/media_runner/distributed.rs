//! Distributed split-transcode-stitch pipeline stages (`Split`, `TranscodeChunk`, `StitchChunks`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use stream_core::{
    built_in_profiles, resolve_effective_packaging_layout, AbrProfile, ChunkFanoutItem,
    ChunkOutputTrack, ConcatChunksRequest, ConcatRungSpec, CoreError, DistributedChunkMeta,
    PackageRequest, ProgressSink, SplitChunksRequest, StorageKeys, TranscodeRequest,
    TranscoderConfig, WorkerChunkCompleteRequest, WorkerChunkFanoutRequest, WorkerCompletionReport,
    WorkerJobManifest, WorkerPresignedDownloadTarget,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::control_client::WorkerActiveState;

use super::heartbeat::{RunnerFailure, RunnerHeartbeatGuard};
use super::uploader::{
    ArtifactUploadItem, StreamArtifactUploader, StreamUploaderConfig, UploadPhase,
    UploadProgressTracker, MAX_CONCURRENT_ARTIFACT_UPLOADS,
};
use super::MediaPipelineRunner;

impl MediaPipelineRunner {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn try_run_distributed_split(
        &self,
        manifest: &WorkerJobManifest,
        input_path: &Path,
        probe: &stream_core::MediaProbe,
        profiles: &[AbrProfile],
        effective_transcoder: &TranscoderConfig,
        stage_timings_ms: &mut HashMap<String, u64>,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<bool, RunnerFailure> {
        let _ = self
            .control
            .report_progress(&manifest.job_id, 14, "splitting_chunks")
            .await;
        let split_dir = staging_dir.join("split");
        let split_dir_cleanup = split_dir.clone();
        let split_started = std::time::Instant::now();
        let split_artifacts = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.transcoder.split_source_chunks(
                SplitChunksRequest {
                    video_id: manifest.video_id.clone(),
                    input_path: input_path.to_path_buf(),
                    output_dir: split_dir,
                    probe: probe.clone(),
                    profiles: profiles.to_vec(),
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: effective_transcoder.chunk_max_parallel,
                    max_fps: effective_transcoder.max_fps,
                },
                cancel.clone(),
            ) => res.map_err(RunnerFailure::plain)?,
        };
        if split_artifacts.chunk_paths.len() <= 1 {
            let _ = tokio::fs::remove_dir_all(&split_dir_cleanup).await;
            return Ok(false);
        }
        let split_ms = u64::try_from(split_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("split".to_string(), split_ms);

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(true);
        }

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, false)
                .await;
        }

        let mut upload_items = Vec::new();
        let mut chunk_source_keys = Vec::with_capacity(split_artifacts.chunk_paths.len());
        for (idx, chunk_path) in split_artifacts.chunk_paths.iter().enumerate() {
            let rel = format!("chunk_{idx:04}.mkv");
            let key = StorageKeys::chunk_intermediate(&manifest.video_id, &rel)
                .map_err(RunnerFailure::plain)?;
            chunk_source_keys.push((idx as u32, key.clone()));
            upload_items.push(ArtifactUploadItem {
                key,
                path: chunk_path.clone(),
                phase: UploadPhase::Media,
            });
        }

        let mut audio_key = None;
        if let Some(audio_path) = split_artifacts.audio_path.as_deref() {
            if tokio::fs::try_exists(audio_path).await.unwrap_or(false) {
                let key = StorageKeys::chunk_intermediate(&manifest.video_id, "audio.m4a")
                    .map_err(RunnerFailure::plain)?;
                audio_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: audio_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut poster_key = None;
        if let Some(poster_path) = split_artifacts.poster_path.as_deref() {
            if tokio::fs::try_exists(poster_path).await.unwrap_or(false) {
                let key = StorageKeys::poster_thumbnail(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                poster_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: poster_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut storyboard_sprite_key = None;
        if let Some(sprite_path) = split_artifacts.storyboard_sprite_path.as_deref() {
            if tokio::fs::try_exists(sprite_path).await.unwrap_or(false) {
                let key = StorageKeys::storyboard_sprite(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                storyboard_sprite_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: sprite_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut storyboard_vtt_key = None;
        if let Some(vtt_path) = split_artifacts.storyboard_vtt_path.as_deref() {
            if tokio::fs::try_exists(vtt_path).await.unwrap_or(false) {
                let key = StorageKeys::storyboard_vtt(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                storyboard_vtt_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: vtt_path.to_path_buf(),
                    phase: UploadPhase::Playlist,
                });
            }
        }

        let upload_started_inst = std::time::Instant::now();
        let manifest_arc = Arc::new(manifest.clone());
        let mut uploader = StreamArtifactUploader::spawn(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
        );
        *upload_started = true;
        for item in upload_items {
            if let Err(err) = uploader.enqueue(item).await {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        }
        uploader.finish().await.map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_dir_all(&split_dir_cleanup).await;
        let split_upload_ms =
            u64::try_from(upload_started_inst.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("split_upload".to_string(), split_upload_ms);

        let total_chunks = chunk_source_keys.len() as u32;
        let parent_meta = DistributedChunkMeta {
            chunk_index: None,
            total_chunks: Some(total_chunks),
            chunk_source_key: None,
            audio_key: audio_key.clone(),
            poster_key: poster_key.clone(),
            storyboard_sprite_key: storyboard_sprite_key.clone(),
            storyboard_vtt_key: storyboard_vtt_key.clone(),
            duration_secs: Some(probe.duration_secs),
            source_width: Some(probe.display_width),
            source_height: Some(probe.display_height),
            target_fps: Some(split_artifacts.target_fps),
            target_fps_rational: split_artifacts.target_fps_rational,
            include_audio: split_artifacts.include_audio,
            profiles: split_artifacts.planned_profiles.clone(),
            chunk_output_keys: Vec::new(),
            completed_chunks: Vec::new(),
            stage_timings_ms: stage_timings_ms.clone(),
        };

        let mut chunks = Vec::with_capacity(chunk_source_keys.len());
        for (chunk_idx, chunk_key) in chunk_source_keys {
            let child_meta = DistributedChunkMeta {
                chunk_index: Some(chunk_idx),
                total_chunks: Some(total_chunks),
                chunk_source_key: Some(chunk_key.clone()),
                source_width: Some(probe.display_width),
                source_height: Some(probe.display_height),
                target_fps: Some(split_artifacts.target_fps),
                target_fps_rational: split_artifacts.target_fps_rational,
                include_audio: false,
                profiles: split_artifacts.planned_profiles.clone(),
                ..Default::default()
            };
            let chunk_meta_json = serde_json::to_string(&child_meta).map_err(|err| {
                RunnerFailure::plain(CoreError::External(format!(
                    "failed serializing child chunk meta: {err}"
                )))
            })?;
            chunks.push(ChunkFanoutItem {
                chunk_index: chunk_idx,
                chunk_source_key: chunk_key,
                chunk_meta_json,
            });
        }

        heartbeat.stop_and_await().await;
        let fanout_req = WorkerChunkFanoutRequest {
            parent_meta,
            chunks,
            worker_id: Some(self.config.worker_id.clone()),
            attempt: Some(i32::try_from(manifest.attempt).unwrap_or(i32::MAX)),
        };
        if let Err(err) = self
            .control
            .complete_split_fanout(&manifest.job_id, &fanout_req)
            .await
        {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(true);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(true)
    }

    pub(super) async fn run_chunk_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let chunk_meta = manifest.chunk_meta.as_ref();
        let unknown_chunk_floor = self.config.min_free_staging_bytes / 4;
        let est_chunk_bytes = self
            .transfer
            .source_size(manifest)
            .await
            .unwrap_or(unknown_chunk_floor);
        self.check_staging_headroom_async(
            est_chunk_bytes,
            &format!("chunk '{}'", manifest.source_key),
        )
        .await?;
        let chunk_idx = manifest
            .chunk_index
            .or_else(|| chunk_meta.and_then(|m| m.chunk_index))
            .unwrap_or(0);
        let chunk_filename = format!("chunk_{chunk_idx:04}.mkv");
        let chunk_path = staging_dir.join(&chunk_filename);
        let mut stage_timings_ms = HashMap::new();

        let dl_started = std::time::Instant::now();
        let noop_progress: ProgressSink = Arc::new(|_| {});
        self.transfer
            .download_source(manifest, &chunk_path, noop_progress.clone(), cancel)
            .await
            .map_err(RunnerFailure::plain)?;
        stage_timings_ms.insert(
            "download".to_string(),
            u64::try_from(dl_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let probe_started = std::time::Instant::now();
        let mut probe = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.inspector.probe_with_cancel(&chunk_path, cancel.clone()) => res.map_err(RunnerFailure::plain)?,
        };
        stage_timings_ms.insert(
            "probe".to_string(),
            u64::try_from(probe_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        // Lock target FPS and target display geometry to split's authoritative plan so every
        // chunk encodes identical timebase/GOP/dimensions even on VFR or short-tail sources.
        let planned_rational_fps = chunk_meta
            .and_then(|m| m.target_fps_rational)
            .filter(|&(n, d)| n > 0 && d > 0);
        let planned_fps = chunk_meta.and_then(|m| m.target_fps).filter(|&f| f > 0);
        if let Some((num, den)) = planned_rational_fps {
            probe.fps = f64::from(num) / f64::from(den);
        } else if let Some(fps) = planned_fps {
            probe.fps = f64::from(fps);
        }
        if let (Some(w), Some(h)) = (
            chunk_meta.and_then(|m| m.source_width).filter(|&w| w > 0),
            chunk_meta.and_then(|m| m.source_height).filter(|&h| h > 0),
        ) {
            probe.display_width = w;
            probe.display_height = h;
        }
        let mut effective_transcoder = self.build_effective_transcoder_config(manifest, probe.fps);
        if let Some(fps) = planned_fps.or_else(|| {
            planned_rational_fps.map(|(n, d)| (f64::from(n) / f64::from(d)).round().max(1.0) as u32)
        }) {
            effective_transcoder.max_fps =
                Some(planned_rational_fps.map_or(fps, |(n, d)| fps.max(n.div_ceil(d))));
        }
        let profiles = chunk_meta
            .filter(|m| !m.profiles.is_empty())
            .map(|m| m.profiles.clone())
            .unwrap_or_else(|| {
                if manifest.transcode.profiles.is_empty() {
                    built_in_profiles()
                        .into_iter()
                        .filter(|p| matches!(p.name.as_str(), "360p" | "480p" | "720p" | "1080p"))
                        .collect()
                } else {
                    manifest.transcode.profiles.clone()
                }
            });
        for profile in &profiles {
            StorageKeys::validate_profile_segment(&profile.name).map_err(RunnerFailure::plain)?;
        }

        let chunk_out_dir = staging_dir.join(format!("out_{chunk_idx:04}"));
        let tx_started = std::time::Instant::now();
        let artifacts = self
            .transcoder
            .transcode_chunk_video(
                TranscodeRequest {
                    video_id: manifest.video_id.clone(),
                    input_path: chunk_path.clone(),
                    output_dir: chunk_out_dir,
                    probe,
                    profiles,
                    accel: effective_transcoder.accel,
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_split_min_duration_secs: 0,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: 1,
                    remux_if_compatible: false,
                    encode_preset: Some(effective_transcoder.encode_preset.clone()),
                    ffmpeg_threads: effective_transcoder.ffmpeg_threads,
                    max_fps: effective_transcoder.max_fps,
                    encryption: None,
                },
                noop_progress,
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_file(&chunk_path).await;
        stage_timings_ms.insert(
            "transcode".to_string(),
            u64::try_from(tx_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, false)
                .await;
        }

        let mut output_tracks = Vec::with_capacity(artifacts.tracks.len());
        let mut upload_items = Vec::with_capacity(artifacts.tracks.len());
        for track in &artifacts.tracks {
            let rel = format!("out_{chunk_idx:04}/video_{}.mp4", track.profile_name);
            let key = StorageKeys::chunk_intermediate(&manifest.video_id, &rel)
                .map_err(RunnerFailure::plain)?;
            output_tracks.push(ChunkOutputTrack {
                profile_name: track.profile_name.clone(),
                object_key: key.clone(),
                width: track.width,
                height: track.height,
                bitrate_kbps: track.bitrate_kbps,
                fps: track.fps.map(|f| f.round().max(1.0) as u32),
                fps_rational: planned_rational_fps,
            });
            upload_items.push(ArtifactUploadItem {
                key,
                path: track.file_path.clone(),
                phase: UploadPhase::Media,
            });
        }

        let up_started = std::time::Instant::now();
        let manifest_arc = Arc::new(manifest.clone());
        let mut uploader = StreamArtifactUploader::spawn(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
        );
        *upload_started = true;
        for item in upload_items {
            if let Err(err) = uploader.enqueue(item).await {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        }
        uploader.finish().await.map_err(RunnerFailure::plain)?;
        stage_timings_ms.insert(
            "upload".to_string(),
            u64::try_from(up_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        heartbeat.stop_and_await().await;
        let complete_req = WorkerChunkCompleteRequest {
            chunk_index: chunk_idx,
            tracks: output_tracks,
            stage_timings_ms,
            worker_id: Some(self.config.worker_id.clone()),
            attempt: Some(i32::try_from(manifest.attempt).unwrap_or(i32::MAX)),
        };
        if let Err(err) = self
            .control
            .complete_chunk(&manifest.job_id, &complete_req)
            .await
        {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(None);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(None)
    }

    pub(super) async fn run_stitch_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let meta = manifest.chunk_meta.as_ref().ok_or_else(|| {
            RunnerFailure::plain(CoreError::Validation(format!(
                "stitch job '{}' is missing chunk_meta",
                manifest.job_id
            )))
        })?;
        if meta.completed_chunks.is_empty() {
            return Err(RunnerFailure::plain(CoreError::Validation(format!(
                "stitch job '{}' has empty completed_chunks",
                manifest.job_id
            ))));
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 82, "downloading_chunks")
            .await;

        let chunks_root = staging_dir.join("chunks");
        let transcoded_dir = staging_dir.join("transcoded");
        tokio::fs::create_dir_all(&chunks_root)
            .await
            .map_err(|err| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "failed creating stitch chunks directory: {err}"
                )))
            })?;
        tokio::fs::create_dir_all(&transcoded_dir)
            .await
            .map_err(|err| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "failed creating stitch transcoded directory: {err}"
                )))
            })?;

        let mut completed_chunks = meta.completed_chunks.clone();
        completed_chunks.sort_by_key(|c| c.chunk_index);

        let est_chunk_secs = u64::from(manifest.transcode.chunk_segment_secs.max(1));
        let est_stitch_bytes: u64 = completed_chunks
            .iter()
            .flat_map(|c| c.tracks.iter())
            .map(|t| (u64::from(t.bitrate_kbps).saturating_mul(125)).saturating_mul(est_chunk_secs))
            .fold(0u64, u64::saturating_add);
        self.check_staging_headroom_async(
            est_stitch_bytes,
            &format!("stitch '{}'", manifest.job_id),
        )
        .await?;

        let mut download_plan: Vec<(String, PathBuf)> = Vec::new();
        for chunk in &completed_chunks {
            for track in &chunk.tracks {
                let profile_name = StorageKeys::validate_profile_segment(&track.profile_name)
                    .map_err(RunnerFailure::plain)?;
                let rel = format!("out_{:04}/video_{profile_name}.mp4", chunk.chunk_index);
                download_plan.push((track.object_key.clone(), chunks_root.join(rel)));
            }
        }
        if let Some(ref audio_key) = meta.audio_key {
            download_plan.push((audio_key.clone(), transcoded_dir.join("audio.m4a")));
        }

        let dl_started = std::time::Instant::now();
        let keys: Vec<String> = download_plan.iter().map(|(k, _)| k.clone()).collect();
        let mut target_map: HashMap<String, WorkerPresignedDownloadTarget> =
            HashMap::with_capacity(keys.len());
        for key_batch in keys.chunks(1000) {
            let targets = self
                .control
                .presign_downloads(&manifest.job_id, key_batch)
                .await
                .map_err(RunnerFailure::plain)?;
            for t in targets {
                target_map.insert(t.key.clone(), t);
            }
        }

        let dl_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_ARTIFACT_UPLOADS));
        let mut dl_tasks = JoinSet::new();
        let manifest_arc = Arc::new(manifest.clone());
        let child_cancel = cancel.child_token();
        for (key, dest_path) in download_plan {
            let target = target_map.get(&key).cloned().ok_or_else(|| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "presign_downloads omitted target for '{key}'"
                )))
            })?;
            let sem = Arc::clone(&dl_sem);
            let transfer = Arc::clone(&self.transfer);
            let task_manifest = Arc::clone(&manifest_arc);
            let task_cancel = child_cancel.clone();
            dl_tasks.spawn(async move {
                let _permit = sem
                    .acquire_owned()
                    .await
                    .map_err(|_| CoreError::Cancelled)?;
                transfer
                    .download_key_to_file(&task_manifest, &target, &dest_path, &task_cancel)
                    .await
            });
        }
        let mut dl_err: Option<CoreError> = None;
        while let Some(res) = dl_tasks.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if dl_err.is_none() {
                        dl_err = Some(err);
                    }
                    child_cancel.cancel();
                }
                Err(join_err) => {
                    if dl_err.is_none() {
                        dl_err = Some(CoreError::Storage(format!(
                            "chunk download task panicked: {join_err}"
                        )));
                    }
                    child_cancel.cancel();
                }
            }
        }
        if let Some(err) = dl_err {
            return Err(RunnerFailure::plain(err));
        }

        let mut stage_timings_ms = meta.stage_timings_ms.clone();
        stage_timings_ms.insert(
            "stitch_download".to_string(),
            u64::try_from(dl_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 85, "concatenating_chunks")
            .await;
        let concat_started = std::time::Instant::now();
        let mut concat_rungs = Vec::with_capacity(meta.profiles.len());
        for profile in &meta.profiles {
            let profile_name = StorageKeys::validate_profile_segment(&profile.name)
                .map_err(RunnerFailure::plain)?;
            let mut rel_paths = Vec::with_capacity(completed_chunks.len());
            let mut sample_track: Option<&ChunkOutputTrack> = None;
            for chunk in &completed_chunks {
                let track = chunk
                    .tracks
                    .iter()
                    .find(|t| t.profile_name == profile_name)
                    .ok_or_else(|| {
                        RunnerFailure::plain(CoreError::Validation(format!(
                            "chunk {} missing output track for profile '{profile_name}'",
                            chunk.chunk_index
                        )))
                    })?;
                if sample_track.is_none() {
                    sample_track = Some(track);
                }
                rel_paths.push(PathBuf::from(format!(
                    "out_{:04}/video_{profile_name}.mp4",
                    chunk.chunk_index
                )));
            }
            let sample = sample_track.ok_or_else(|| {
                RunnerFailure::plain(CoreError::Validation(format!(
                    "missing sample track for profile '{profile_name}'"
                )))
            })?;
            concat_rungs.push(ConcatRungSpec {
                profile_name: profile_name.to_string(),
                codec: profile.codec,
                width: sample.width,
                height: sample.height,
                bitrate_kbps: sample.bitrate_kbps,
                audio_kbps: meta.include_audio.then_some(profile.audio_kbps),
                fps: sample.fps.or(meta.target_fps),
                fps_rational: sample.fps_rational.or(meta.target_fps_rational),
                chunk_rel_paths: rel_paths,
            });
        }

        let tracks = self
            .transcoder
            .concat_chunk_rungs(
                ConcatChunksRequest {
                    video_id: manifest.video_id.clone(),
                    chunks_root_dir: chunks_root.clone(),
                    output_dir: transcoded_dir.clone(),
                    include_audio: meta.include_audio,
                    rungs: concat_rungs,
                },
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_dir_all(&chunks_root).await;
        let concat_ms = u64::try_from(concat_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("stitch_concat".to_string(), concat_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "stitch_concat", concat_ms)
            .await;

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, true)
                .await;
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 88, "packaging")
            .await;
        let encryption = manifest
            .encryption
            .as_ref()
            .map(|spec| spec.to_encryption_spec())
            .transpose()
            .map_err(RunnerFailure::plain)?
            .flatten();
        let is_encrypted = encryption.is_some();

        let cmaf_dir = staging_dir.join("cmaf");
        let package_started = std::time::Instant::now();
        let pkg_artifacts = self
            .packager
            .package(
                PackageRequest {
                    video_id: manifest.video_id.clone(),
                    tracks,
                    output_dir: cmaf_dir,
                    manifest_mode: manifest.transcode.manifest_mode,
                    packager: manifest.transcode.packager,
                    packaging_layout: resolve_effective_packaging_layout(
                        manifest.transcode.manifest_mode,
                        manifest.transcode.packaging_layout,
                    ),
                    segment_duration_secs: manifest.transcode.segment_duration_secs.max(1),
                    encryption,
                },
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let pkg_ms = u64::try_from(package_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("package".to_string(), pkg_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "package", pkg_ms)
            .await;
        let _ = tokio::fs::remove_dir_all(&transcoded_dir).await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let upload_progress =
            UploadProgressTracker::new(Arc::clone(&self.control), manifest.job_id.clone());
        let uploader = StreamArtifactUploader::spawn_with_progress(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
            upload_progress.clone(),
        );
        let up_started = std::time::Instant::now();
        self.stream_packaged_artifacts(
            manifest,
            &pkg_artifacts,
            None,
            0,
            &upload_progress,
            upload_started,
            uploader,
        )
        .await
        .map_err(RunnerFailure::plain)?;
        let up_ms = u64::try_from(up_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("upload".to_string(), up_ms);

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        heartbeat.stop_and_await().await;

        let report = WorkerCompletionReport {
            duration_secs: meta.duration_secs.unwrap_or(0.0),
            source_width: meta.source_width.unwrap_or(0),
            source_height: meta.source_height.unwrap_or(0),
            has_dash: pkg_artifacts.has_dash,
            encryption_mode: if is_encrypted {
                "aes128".to_string()
            } else {
                "none".to_string()
            },
            storyboard_key: meta.storyboard_vtt_key.clone(),
            poster_key: meta.poster_key.clone(),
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
}
