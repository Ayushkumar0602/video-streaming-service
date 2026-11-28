# 01 — Streaming Protocols & Adaptive Bitrate (ABR) Research

## 1. Why Adaptive Bitrate (ABR) Streaming?

A single monolithic `.mp4` file fails under real-world network diversity:
- High-bitrate 1080p/4K files stall on mobile/throttled connections.
- Low-bitrate 360p files look blocky on desktop and Smart TVs.
- Seeking requires parsing `moov` metadata and fetching large byte ranges over unstable connections.

**ABR streaming** splits a video into short, independently decodable **time segments** (e.g., 6 seconds each) encoded at multiple resolution/bitrate rungs (an **ABR ladder**). A lightweight text **manifest** indexes those rungs so the client player (`hls.js`, `shaka-player`, AVPlayer, ExoPlayer) continuously measures throughput and buffer health, seamlessly switching quality mid-playback without stalling.

---

## 2. Protocol Landscape: HLS vs MPEG-DASH vs CMAF

Historically, platforms had to package and store **two completely separate copies** of every video:
- **Apple HLS** using MPEG-2 Transport Stream (`.ts`) segments.
- **MPEG-DASH** using fragmented MP4 (`fMP4` / `.m4s`) segments.

### Modern Convergence: CMAF (`fMP4`) Single-Storage

**CMAF (Common Media Application Format)** standardizes fragmented MP4 (`ISOBMFF`) segments so **both HLS (v7+) and MPEG-DASH consume the exact same physical `.m4s` segment files on disk/S3**:

```mermaid
flowchart TD
    A["Transcoded ABR Ladder (1080p, 720p, 480p, 360p + Audio)"] --> B["CMAF Packager (Shaka Packager v3)"]
    B --> C["Single Physical Storage (init.mp4 + seg_N.m4s)"]
    C --> D["HLS Master & Media Playlists (master.m3u8)"]
    C --> E["MPEG-DASH Manifest (manifest.mpd)"]
    D --> F["Safari / iOS / hls.js"]
    E --> G["Chrome / Android / Shaka Player"]
```

### Concrete Benefits of CMAF Single-Storage
1. **~50% Storage Reduction:** One set of `.m4s` media segments serves both HLS and DASH instead of duplicating `.ts` + `.m4s`.
2. **5–10% Lower Egress Overhead:** `.ts` carries 188-byte packet headers and padding overhead; `fMP4` removes this bloat.
3. **Unified Edge / CDN Cache:** Apple and Android/Web viewers request the exact same segment URLs, eliminating cache fragmentation and boosting cache hit ratios.
4. **Future Codec & DRM Compatibility:** HEVC, AV1, and Common Encryption (`cbcs` / `cenc` for FairPlay, Widevine, PlayReady) require `fMP4`; legacy `.ts` cannot support AV1 or modern unified DRM cleanly.

---

## 3. HLS (`master.m3u8` / `index.m3u8`) Specification Rules

To comply with the **Apple HLS Authoring Specification** and work reliably across iOS, Safari, macOS, Android, and `hls.js`:

1. **Multivariant (Master) Playlist (`master.m3u8`):**
   - Must declare `#EXT-X-VERSION:7` (required for `fMP4` + `#EXT-X-MAP`).
   - Must declare `#EXT-X-INDEPENDENT-SEGMENTS` so players know every segment starts with an IDR keyframe and can safely switch rungs at any segment boundary.
   - Must include explicit `BANDWIDTH`, `AVERAGE-BANDWIDTH`, `RESOLUTION`, `FRAME-RATE`, and `CODECS` attributes on every `#EXT-X-STREAM-INF` entry.
   - Must use **relative URLs** (`v_1080p/playlist.m3u8`) so the directory tree is portable across localhost, reverse proxies, S3, and multi-CDN origins.
   - Separate audio via `#EXT-X-MEDIA:TYPE=AUDIO` (`GROUP-ID="audio"`) rather than muxing audio redundantly into every video rung—saving audio storage and bandwidth during quality switches.

```m3u8
#EXTM3U
#EXT-X-VERSION:7
#EXT-X-INDEPENDENT-SEGMENTS

#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="Default",DEFAULT=YES,AUTOSELECT=YES,URI="a_default/playlist.m3u8"

#EXT-X-STREAM-INF:BANDWIDTH=4800000,AVERAGE-BANDWIDTH=3800000,RESOLUTION=1920x1080,FRAME-RATE=30.000,CODECS="avc1.64002a,mp4a.40.2",AUDIO="audio"
v_1080p/playlist.m3u8

#EXT-X-STREAM-INF:BANDWIDTH=2400000,AVERAGE-BANDWIDTH=1900000,RESOLUTION=1280x720,FRAME-RATE=30.000,CODECS="avc1.64001f,mp4a.40.2",AUDIO="audio"
v_720p/playlist.m3u8
```

2. **Media Playlist (`playlist.m3u8`):**
   - Must declare `#EXT-X-PLAYLIST-TYPE:VOD` for completed VOD assets (tells players the asset is static, enables full timeline scrubbing, and stops playlist polling).
   - Must declare `#EXT-X-MAP:URI="init.mp4"` before segments (holds `ftyp` + `moov` initialization boxes).

---

## 4. Keyframe / GOP Alignment & Segment Duration

**Strict GOP (Group of Pictures) alignment** across every rung in the ABR ladder is mandatory. If 720p has a keyframe at `t=4.0s` and 1080p has one at `t=4.5s`, switching up at `t=4.0s` stalls the decoder.

### Standard Alignment Parameters
| Parameter | VOD Value | Future Live Value | Reason |
| :--- | :--- | :--- | :--- |
| **Keyframe (IDR) Interval** | **2 seconds** | **1–2 seconds** | Clean alignment across 24/25/30/60 fps sources |
| **Segment Duration** | **6 seconds** | **2–4 seconds** | 6s VOD = 3 GOPs/segment; minimizes HTTP request & S3 GET overhead while keeping startup fast |
| **Scene-Cut Keyframes** | **Disabled** (`-sc_threshold 0`) | **Disabled** | Prevents encoders from inserting unaligned keyframes on sudden cuts |
| **Closed GOP / IDR** | **Required** | **Required** | Guarantees every segment decodes independently without referencing prior segments |

> **Divisibility Rule:** `#EXT-X-TARGETDURATION` must be an integer multiple of the keyframe interval (`2s` GOP → `6s` segment = exact 3 GOPs).

---

## 5. Individual `.m4s` Segments vs Single-File `EXT-X-BYTERANGE`

| Dimension | Individual `.m4s` Segments (Chosen Default) | Single-File `fMP4` + `EXT-X-BYTERANGE` |
| :--- | :--- | :--- |
| **CDN & Reverse-Proxy Caching** | **Universal.** Every `.m4s` file is an immutable whole object (`max-age=31536000, immutable`). | Risky without CDN slice-caching; poorly configured CDNs fetch the entire multi-GB file on a single byte-range miss. |
| **Player Compatibility** | **100%** across `hls.js`, Safari, iOS, Android, Smart TVs, DASH. | Occasional edge-case bugs on older embedded/Smart TV HLS players. |
| **Future Live Compatibility** | **Seamless.** Live streaming appends new `.m4s` segments directly. | Incompatible with live sliding-window streaming. |
| **S3 Request Count** | Higher (1 GET per 6s segment), easily mitigated by CDN / Origin Shield. | Lower origin GETs, higher origin amplification risk on uncached seeks. |

**Decision:** Standardize on **individual `.m4s` segments (`6s` VOD)** for universal compatibility, clean immutable caching, and seamless alignment with future live streaming.

---

## 6. Reference Study: ImageKit Adaptive Bitrate Streaming

We analyzed [ImageKit's Adaptive Bitrate Streaming architecture](https://imagekit.io/docs/adaptive-bitrate-streaming) for developer UX and delivery insights:

### What ImageKit Does Well
1. **Declarative URL & Ladder API:** Appending `ik-master.m3u8?tr=sr-360_480_720_1080` or `ik-master.mpd?tr=sr-...` lets developers request specific resolution subsets without touching transcode configs.
2. **Dual HLS + DASH Parity:** Both `.m3u8` and `.mpd` endpoints exist for every video asset.
3. **Async Readiness Lifecycle:** First request while encoding returns **`202 Accepted`** (signaling processing in progress); subsequent ready requests return **`200 OK`** with cacheable manifests.
4. **No-Upscale Guardrail:** Never wastes compute or bandwidth generating 1080p from a 720p source.

### How We Adopt & Adapt This for an Open-Source Self-Hosted Service
| Concept | Our MVP Design | Why |
| :--- | :--- | :--- |
| **Manifest Endpoints** | `GET /v1/videos/{id}/master.m3u8` & `manifest.mpd` (plus optional `?profiles=360,720` filter) | Clean developer ergonomics; `?profiles=` filters the multivariant manifest on the fly without re-encoding. |
| **Async Readiness (`202` vs `200`)** | Return **`202 Accepted`** with `Retry-After` & JSON status while `status != ready`; return **`200 OK`** once ready | Prevents player errors during upload/transcode and matches standard cloud video APIs. |
| **Pre-emptive vs On-Demand Encoding** | Configurable default ladder (pre-encoded on upload) + optional lazy/on-demand encoding for expensive tiers (e.g., 4K / AV1) later | Keeps local MVP fast and predictable while saving compute on cold/rarely-watched tiers in future HLD. |
| **No-Upscale Rule** | Always cap ladder rungs at `min(source_height, target_rung)` | Eliminates wasted CPU, disk, and bandwidth. |
