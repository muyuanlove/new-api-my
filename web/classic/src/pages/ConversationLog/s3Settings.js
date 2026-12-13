/*
Copyright (C) 2025 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/

// Additional targets are controlled outside Semi Form. Never let a stale form
// array resurrect a removed target or discard a newly added target on save.
export function mergeS3FormValues(s3, formS3 = {}) {
  return {
    ...s3,
    ...formS3,
    // Proxy inputs and extra targets are controlled outside Semi Form.
    proxy: s3.proxy,
    additional_targets: s3.additional_targets || [],
  };
}

// Both connection testing and rotation status accept a single flat S3Setting.
// An allowlist prevents other targets (and their credentials) from being sent.
export function singleS3Target(s3, target = s3) {
  return {
    enabled: Boolean(s3.enabled && target.enabled),
    endpoint: target.endpoint,
    region: target.region,
    bucket: target.bucket,
    access_key: target.access_key,
    secret_key: target.secret_key,
    proxy: target.proxy && {
      url: target.proxy.url,
      username: target.proxy.username,
      password: target.proxy.password,
      password_ref: target.proxy.password_ref,
    },
    prefix: target.prefix,
    rotation_enabled: Boolean(target.rotation_enabled),
    rotation_max_objects: target.rotation_max_objects,
    upload_concurrency: s3.upload_concurrency,
    delete_local_after_upload: s3.delete_local_after_upload,
  };
}

export function formatBytes(bytes, { iec = false, locale } = {}) {
  if (!bytes || bytes <= 0) return '0 B';
  const units = iec
    ? ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB']
    : ['B', 'KB', 'MB', 'GB', 'TB'];
  let value = Number(bytes);
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx += 1;
  }
  if (iec) {
    const digits = idx === 0 ? 0 : 2;
    const size = value.toLocaleString(locale, {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
    return `${size} ${units[idx]}`;
  }
  return `${value.toFixed(value >= 100 || idx === 0 ? 0 : 2)} ${units[idx]}`;
}

export function proxyIssue(target) {
  const proxy = target.proxy || {};
  const raw = proxy.url?.trim() || '';
  const user = proxy.username || '';
  const password = proxy.password || '';
  const hasPassword = Boolean(password || proxy.password_ref);
  if (!raw) return user || hasPassword ? 'credentials' : '';
  try {
    const url = new URL(raw);
    if (
      !/^(?:https?|socks5):\/\/[^\s/@?#]+:[0-9]+\/?$/i.test(raw) ||
      !url.hostname ||
      url.username ||
      url.password ||
      (url.port && Number(url.port) === 0)
    )
      return 'address';
  } catch {
    return 'address';
  }
  if (
    (user || hasPassword) &&
    (!user.trim() ||
      user.includes(':') ||
      !hasPassword ||
      new TextEncoder().encode(user).length > 255 ||
      new TextEncoder().encode(password).length > 255)
  )
    return 'credentials';
  const endpoint = target.endpoint?.trim() || '';
  if (endpoint.includes('://') && !/^https:\/\//i.test(endpoint))
    return 'https';
  return '';
}
