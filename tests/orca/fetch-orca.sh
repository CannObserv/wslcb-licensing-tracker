#!/usr/bin/env bash
# Put guidepup's Orca bundle where guidepup looks for it, its checksum first (#361).
# From gregoryfoster/skills trial/orca/ at b7762f18. It replaces `npx
# @guidepup/setup install`: the version and sum are the ones in
# @guidepup/guidepup 0.41.1's manifest.json, for kernel 7 (Ubuntu 26.04).
set -euo pipefail
version=0.3.0-51.2
sum=4d90fe47d15bdfb0c1b8361d0abd15b8d93d43caa094863195d8ed6880589839
file="guidepup-orca-$version.tar.gz"
dir="${GUIDEPUP_SCREEN_READERS_PATH:-$HOME/.cache/guidepup}/orca/7/$version"
mkdir -p "$dir/extracted"
curl -sSfL --retry 3 -o "$dir/$file" \
  "https://github.com/guidepup/orca/releases/download/$version/$file"
echo "$sum  $dir/$file" | sha256sum -c -
tar -xzf "$dir/$file" -C "$dir/extracted"
# guidepup gives Orca five seconds to start, and a fresh machine's first start
# took 2.6 to 5.3 in the trial. Compile it and load it once first.
python3 -m compileall -q "$dir/extracted/lib"
"$dir/extracted/bin/orca" --version
