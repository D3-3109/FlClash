#!/usr/bin/env bash
set -euo pipefail

# Pin the packaging tool used by flutter_distributor. appdmg 0.6.6 still has
# an open race where macOS can auto-unmount the volume before its detach step.
npm install -g appdmg@0.6.6

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
chmod +x "$script_dir/hdiutil"
echo "$script_dir" >> "$GITHUB_PATH"
