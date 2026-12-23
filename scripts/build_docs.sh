#!/usr/bin/env bash
# Build the docs site, including the pyngb wheel that the in-browser converter
# (docs/ngb-to-csv.md) loads. Preview with: python -m http.server -d site
set -euo pipefail
cd "$(dirname "$0")/.."

uv run --extra docs ${UV_RUN_FLAGS:-} zensical build
rm -rf site/converter/*.whl site/converter/__pycache__
uv build --wheel --out-dir site/converter
rm -f site/converter/.gitignore

wheels=(site/converter/*.whl)
printf '{"wheel": "%s"}\n' "$(basename "${wheels[0]}")" > site/converter/wheel.json

# Browsers keep these files for hours. A folder named after their contents
# means a page never runs one release's script with another one's Python.
styles=site/stylesheets/converter.css
version=$(cat site/converter/* "$styles" | sha256sum | cut -c1-12)
mkdir "site/$version"
mv site/converter/* "site/$version/"
mv "site/$version" site/converter/
find site -name '*.html' -exec sed -i \
    -e "s|converter/app\.js|converter/$version/app.js|g" \
    -e "s|stylesheets/converter\.css|stylesheets/converter.css?v=$version|g" {} +
grep -q "converter/$version/app.js" site/ngb-to-csv/index.html
