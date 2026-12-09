((root) => {
  'use strict';

  function decodeBase64UrlToUtf8(seg) {
    const normalized = String(seg || '').replace(/-/g, '+').replace(/_/g, '/');
    const padLen = (4 - (normalized.length % 4)) % 4;
    const padded = normalized + '='.repeat(padLen);
    if (typeof atob === 'function') {
      const bin = atob(padded);
      const bytes = Uint8Array.from(bin, (ch) => ch.charCodeAt(0));
      return new TextDecoder().decode(bytes);
    }
    if (typeof Buffer !== 'undefined') {
      return Buffer.from(padded, 'base64').toString('utf8');
    }
    return null;
  }

  function parseJwtClaims(token) {
    const raw = String(token || '').trim();
    if (!raw) return null;
    const parts = raw.split('.');
    if (parts.length !== 3 || parts.some((p) => p.length === 0)) {
      return null;
    }
    try {
      const jsonStr = decodeBase64UrlToUtf8(parts[1]);
      if (!jsonStr) return null;
      const parsed = JSON.parse(jsonStr);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        return null;
      }
      return parsed;
    } catch {
      return null;
    }
  }

  function formatCountdownSeconds(totalSecs) {
    const secs = Math.max(0, Math.floor(Number(totalSecs) || 0));
    if (secs < 60) {
      return `${secs}s`;
    }
    if (secs < 3600) {
      const m = Math.floor(secs / 60);
      const s = secs % 60;
      return `${m}m ${String(s).padStart(2, '0')}s`;
    }
    const h = Math.floor(secs / 3600);
    const m = Math.floor((secs % 3600) / 60);
    return `${h}h ${String(m).padStart(2, '0')}m`;
  }

  function evaluateTokenExpiry(token, nowMs = Date.now(), warnThresholdSecs = 300) {
    const claims = parseJwtClaims(token);
    if (!claims) {
      return {
        isJwt: false,
        status: 'non_jwt',
        shouldWarn: false,
        remainingSecs: null,
        exp: null,
        claims: null,
      };
    }

    const expNum = Number(claims.exp);
    if (claims.exp === undefined || claims.exp === null || !Number.isFinite(expNum)) {
      return {
        isJwt: true,
        status: 'no_exp',
        shouldWarn: false,
        remainingSecs: null,
        exp: null,
        claims,
      };
    }

    const nowSecs = Math.floor(Number(nowMs) / 1000);
    const remainingSecs = Math.max(0, Math.floor(expNum - nowSecs));
    if (remainingSecs <= 0) {
      return {
        isJwt: true,
        status: 'expired',
        shouldWarn: true,
        remainingSecs: 0,
        exp: expNum,
        claims,
      };
    }

    if (remainingSecs < warnThresholdSecs) {
      return {
        isJwt: true,
        status: 'expiring_soon',
        shouldWarn: true,
        remainingSecs,
        exp: expNum,
        claims,
      };
    }

    return {
      isJwt: true,
      status: 'ok',
      shouldWarn: false,
      remainingSecs,
      exp: expNum,
      claims,
    };
  }

  const exported = {
    parseJwtClaims,
    formatCountdownSeconds,
    evaluateTokenExpiry,
  };

  root.StreamJwtSession = exported;
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = exported;
  }
})(typeof globalThis !== 'undefined' ? globalThis : window);
