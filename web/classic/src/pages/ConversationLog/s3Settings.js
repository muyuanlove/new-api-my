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
    prefix: target.prefix,
    rotation_enabled: Boolean(target.rotation_enabled),
    rotation_max_objects: target.rotation_max_objects,
    upload_concurrency: s3.upload_concurrency,
    delete_local_after_upload: s3.delete_local_after_upload,
  };
}
