#!/usr/bin/env bash
# Encrypt report files in place before a workflow uploads them (FILE -> FILE.enc, plaintext removed).
# Usage reports are for the owner only.
#
#   TELEMETRY_ARTIFACT_KEY=<passphrase> scripts/encrypt_reports.sh telemetry/*.json
#
# Without TELEMETRY_ARTIFACT_KEY nothing is encrypted and the script says so; the upload steps take
# only *.enc files, so nothing is published either. To read a downloaded report:
#
#   openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -in FILE.enc -out FILE   # asks for the passphrase
set -euo pipefail

if [ -z "${TELEMETRY_ARTIFACT_KEY:-}" ]; then
  echo "::notice title=Report not uploaded::TELEMETRY_ARTIFACT_KEY is not set; the report stays on the runner."
  exit 0
fi
for file in "$@"; do
  [ -f "$file" ] || continue
  openssl enc -aes-256-cbc -pbkdf2 -iter 600000 -salt -pass env:TELEMETRY_ARTIFACT_KEY -in "$file" -out "$file.enc"
  rm -f -- "$file"
done
