#!/bin/sh
# Builds the static demo: the real UI plus a simulated server.
# Usage: demo/build.sh [output directory]
set -eu
cd "$(dirname "$0")/.."
out=${1:-demo/dist}
mkdir -p "$out"
cp internal/inbox/web/app.js internal/inbox/web/style.css demo/demo.js demo/demo.css "$out/"
sed -e 's|<title>.*</title>|<title>Webhook inbox demo</title>|' \
    -e 's|<link rel="stylesheet" href="style.css">|&\n<link rel="stylesheet" href="demo.css">|' \
    -e 's|<script src="app.js" defer></script>|<script src="demo.js" defer></script>\n&|' \
    internal/inbox/web/index.html > "$out/index.html"
grep -q demo.css "$out/index.html" && grep -q demo.js "$out/index.html"
