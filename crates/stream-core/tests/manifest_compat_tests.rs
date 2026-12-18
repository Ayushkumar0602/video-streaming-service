use stream_core::{
    parse_manifest_stream, resource_sort_rank, validate_manifest_stream, AuthMode,
    DistributedTranscodeSpec, ManifestResource, PlatformManifestV1, PlaybackPlaneSpec,
    ResourceMetadata, TenantQuotaResource, TenantQuotaSpec, MANIFEST_API_VERSION,
    MANIFEST_API_VERSION_V1ALPHA2,
};

#[test]
fn legacy_v1alpha1_manifest_without_new_fields_parses_and_validates_with_safe_defaults() {
    let yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: legacy-prod
spec:
  compute:
    topology: split
    worker_executor: embedded
    max_concurrent_jobs: 4
  job_queue:
    provider: sql_poll
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
"#;
    let parsed = PlatformManifestV1::parse_yaml_or_json(yaml).expect("v1alpha1 must parse");
    assert_eq!(parsed.api_version, MANIFEST_API_VERSION);
    assert!(parsed.validate(false).is_ok());
    assert_eq!(parsed.spec.playback_plane, None);
    assert_eq!(parsed.spec.distributed_transcode, None);
    assert_eq!(parsed.spec.quotas, None);
    assert_eq!(parsed.spec.media_defaults.max_fps, None);
    assert!(!parsed.spec.media_defaults.distributed_chunking);
    assert_eq!(parsed.spec.media_defaults.distributed_split_min_secs, 300);

    let serialized = parsed.redacted().to_yaml().expect("serialize");
    assert!(!serialized.contains("playback_plane"));
    assert!(!serialized.contains("distributed_transcode"));
    assert!(!serialized.contains("quotas"));
}

#[test]
fn v1alpha2_manifest_supports_playback_plane_distributed_transcode_and_quotas() {
    let yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: three-plane-prod
spec:
  compute:
    topology: eks
    worker_executor: kubernetes_job
    worker_image: ghcr.io/example/stream-worker:v2
    max_concurrent_jobs: 8
  job_queue:
    provider: redis_streams
  auth_idp:
    mode: oidc
    jwks_uri: https://auth.example.com/.well-known/jwks.json
    tenant_claim: org_id
  media_defaults:
    profiles: ["360p", "720p", "1080p"]
    max_fps: 60
    encode_preset: slow
  playback_plane:
    auth_mode: oidc
    cookie_enabled: true
    suppress_unsigned_direct_urls: true
    streams_rate_limit_rps: 200
    streams_rate_limit_burst: 400
  distributed_transcode:
    enabled: true
    split_min_secs: 180
  quotas:
    - tenant_id: "*"
      max_storage_bytes: 10737418240
      max_concurrent_uploads: 5
      max_active_jobs: 10
      max_video_duration_secs: 3600
      max_source_pixels: 8294400
    - tenant_id: acme-corp
      max_storage_bytes: 107374182400
      max_concurrent_uploads: 20
"#;
    let parsed = PlatformManifestV1::parse_yaml_or_json(yaml).expect("v1alpha2 must parse");
    assert_eq!(parsed.api_version, MANIFEST_API_VERSION_V1ALPHA2);
    assert!(parsed.validate(false).is_ok());

    let pp = parsed.spec.playback_plane.as_ref().expect("playback_plane");
    assert_eq!(pp.auth_mode, Some(AuthMode::Oidc));
    assert_eq!(pp.cookie_enabled, Some(true));
    assert_eq!(pp.suppress_unsigned_direct_urls, Some(true));
    assert_eq!(pp.streams_rate_limit_rps, Some(200));
    assert_eq!(pp.streams_rate_limit_burst, Some(400));

    let dt = parsed
        .spec
        .distributed_transcode
        .as_ref()
        .expect("distributed_transcode");
    assert_eq!(dt.enabled, Some(true));
    assert_eq!(dt.split_min_secs, Some(180));
    assert_eq!(parsed.spec.media_defaults.max_fps, Some(60));
    assert_eq!(parsed.spec.media_defaults.encode_preset, "slow");

    // Validation bounds for PlaybackPlaneSpec and DistributedTranscodeSpec
    let mut bad_dt = parsed.clone();
    bad_dt.spec.distributed_transcode = Some(DistributedTranscodeSpec {
        enabled: Some(true),
        split_min_secs: Some(0),
    });
    assert!(bad_dt.validate(false).is_err());

    let mut bad_pp = parsed;
    bad_pp.spec.playback_plane = Some(PlaybackPlaneSpec {
        auth_mode: Some(AuthMode::Jwt),
        cookie_enabled: Some(true),
        suppress_unsigned_direct_urls: Some(true),
        streams_rate_limit_rps: Some(100),
        streams_rate_limit_burst: Some(0),
    });
    assert!(bad_pp.validate(false).is_err());

    // streams_rate_limit_burst: Some(0) is rejected even when streams_rate_limit_rps is None.
    let mut bad_burst_only = bad_pp.clone();
    bad_burst_only.spec.playback_plane = Some(PlaybackPlaneSpec {
        streams_rate_limit_rps: None,
        streams_rate_limit_burst: Some(0),
        ..Default::default()
    });
    assert!(bad_burst_only.validate(false).is_err());

    // playback_plane.auth_mode: oidc without auth_idp.jwks_uri fails effective auth validation.
    let oidc_missing_jwks = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: oidc-no-jwks
spec:
  playback_plane:
    auth_mode: oidc
"#;
    let parsed_missing = PlatformManifestV1::parse_yaml_or_json(oidc_missing_jwks).unwrap();
    assert!(parsed_missing.validate(false).is_err());

    let rt_oidc_missing_jwks = r#"
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: rt-oidc-no-jwks
spec:
  playback_plane:
    auth_mode: oidc
"#;
    let rt_parsed = parse_manifest_stream(rt_oidc_missing_jwks).unwrap();
    assert!(validate_manifest_stream(&rt_parsed, false).is_err());
}

#[test]
fn multi_doc_stream_with_tenant_quota_parses_sorts_and_validates() {
    let stream_yaml = r#"---
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: core-box
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: global-default-quota
spec:
  tenant_id: "*"
  max_storage_bytes: 5368709120
  max_concurrent_uploads: 3
  max_active_jobs: 4
  max_video_duration_secs: 1800
  max_source_pixels: 8294400
---
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: worker-pool
spec:
  topology: embedded
  worker_executor: embedded
  max_concurrent_jobs: 2
---
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: runtime-v2
spec:
  media_defaults:
    profiles: ["360p", "720p"]
    max_fps: 30
  playback_plane:
    auth_mode: api_key
    cookie_enabled: true
    suppress_unsigned_direct_urls: true
  distributed_transcode:
    enabled: true
    split_min_secs: 240
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: local-default
spec:
  id: local
  provider: local
  enabled: true
"#;

    let mut resources = parse_manifest_stream(stream_yaml).expect("parse multi-doc stream");
    assert_eq!(resources.len(), 5);
    assert!(validate_manifest_stream(&resources, false).is_ok());

    resources.sort_by_key(resource_sort_rank);
    let kinds: Vec<&str> = resources.iter().map(ManifestResource::kind).collect();
    assert_eq!(
        kinds,
        vec![
            "StorageProfile",
            "RuntimePolicy",
            "DispatchPolicy",
            "TenantQuota",
            "DeploymentManifest",
        ]
    );

    if let ManifestResource::TenantQuota(tq) = &resources[3] {
        let policy = tq.spec.to_policy().expect("convert to TenantQuotaPolicy");
        assert_eq!(policy.tenant_id, "*");
        assert_eq!(policy.max_storage_bytes, Some(5_368_709_120));
        assert_eq!(policy.max_concurrent_uploads, Some(3));
        assert_eq!(policy.max_active_jobs, Some(4));
        assert_eq!(policy.max_video_duration_secs, Some(1800));
        assert_eq!(policy.max_source_pixels, Some(8_294_400));
    } else {
        panic!("expected TenantQuota at sorted index 3");
    }

    // Invalid tenant_id & out-of-range i32 counts fail cleanly.
    let bad_tenant = TenantQuotaResource {
        api_version: MANIFEST_API_VERSION_V1ALPHA2.to_string(),
        kind: "TenantQuota".to_string(),
        metadata: ResourceMetadata {
            name: "bad-tenant".to_string(),
            ..Default::default()
        },
        spec: TenantQuotaSpec {
            tenant_id: "invalid tenant id!".to_string(),
            ..Default::default()
        },
    };
    assert!(bad_tenant.validate(false).is_err());

    let bad_count = TenantQuotaResource {
        api_version: MANIFEST_API_VERSION_V1ALPHA2.to_string(),
        kind: "TenantQuota".to_string(),
        metadata: ResourceMetadata {
            name: "bad-count".to_string(),
            ..Default::default()
        },
        spec: TenantQuotaSpec {
            tenant_id: "tenant-1".to_string(),
            max_concurrent_uploads: Some((i32::MAX as u32) + 1),
            ..Default::default()
        },
    };
    assert!(bad_count.validate(false).is_err());

    // Duplicate TenantQuota tenant_id in same stream fails stream validation.
    let dup_quotas = r#"---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: q1
spec:
  tenant_id: tenant-a
  max_active_jobs: 2
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: q2
spec:
  tenant_id: " tenant-a "
  max_active_jobs: 5
"#;
    let dup_resources = parse_manifest_stream(dup_quotas).expect("parse dup quotas");
    assert!(validate_manifest_stream(&dup_resources, false).is_err());
}

#[test]
fn cluster_manifest_rejects_removed_nats_queue_provider() {
    let yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: bad-queue
spec:
  job_queue:
    provider: nats
"#;
    let parsed = PlatformManifestV1::parse_yaml_or_json(yaml).expect("parse");
    assert!(parsed.validate(false).is_err());
}

#[test]
fn unknown_field_and_conflicting_v1alpha1_v1alpha2_keys_rejected() {
    let unknown_field_yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: prod-box
spec:
  hardend: true
"#;
    assert!(
        PlatformManifestV1::parse_yaml_or_json(unknown_field_yaml).is_err(),
        "unknown field typo must be rejected by deny_unknown_fields"
    );
    assert!(parse_manifest_stream(unknown_field_yaml).is_err());

    let conflicting_auth_yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: rt-conflict
spec:
  auth_idp:
    mode: disabled
  playback_plane:
    auth_mode: oidc
"#;
    assert!(
        parse_manifest_stream(conflicting_auth_yaml).is_err(),
        "conflicting auth_idp.mode and playback_plane.auth_mode must fail parse"
    );

    let conflicting_dist_yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: dist-conflict
spec:
  media_defaults:
    distributed_chunking: false
  distributed_transcode:
    enabled: true
"#;
    assert!(
        PlatformManifestV1::parse_yaml_or_json(conflicting_dist_yaml).is_err(),
        "conflicting media_defaults.distributed_chunking and distributed_transcode.enabled must fail"
    );
}

#[test]
fn redacted_scrubs_read_replica_redis_and_profile_userinfo() {
    let yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: prod-redact
spec:
  metadata_store:
    provider: postgres
    max_connections: 32
    read_replica_url_secret: postgres://replica_user:replica_secret@ro.db.internal:5432/vss
  job_queue:
    provider: redis_streams
    endpoint: rediss://:redis_pw@redis.internal:6380/0
  auth_idp:
    mode: oidc
    jwks_uri: https://client:secret@idp.example.com/.well-known/jwks.json
  compute:
    topology: eks
    worker_executor: kubernetes_job
    worker_image: ghcr.io/example/worker:v1
    k8s_bearer_token_secret_ref: raw-inline-token-should-redact
  storage_profiles:
    - id: r2_edge
      provider: r2
      bucket: media
      endpoint: https://key:secret_ep@acct.r2.cloudflarestorage.com
      public_base_url: https://u:p@cdn.example.com
      access_key_id: AKIA_RAW
      secret_access_key: SK_RAW
"#;
    let parsed = PlatformManifestV1::parse_yaml_or_json(yaml).unwrap();
    let redacted_yaml = parsed.redacted().to_yaml().unwrap();
    for leak in [
        "replica_secret",
        "redis_pw",
        "client:secret",
        "raw-inline-token-should-redact",
        "secret_ep",
        "u:p@",
        "AKIA_RAW",
        "SK_RAW",
    ] {
        assert!(
            !redacted_yaml.contains(leak),
            "redacted manifest leaked '{leak}':\n{redacted_yaml}"
        );
    }
    assert!(redacted_yaml.contains("secret://profile/r2_edge"));
}
