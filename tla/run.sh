#!/usr/bin/env bash
# Model-checks the TLA+ specs (tla/README.md) with TLC in Docker.
#
#   tla/run.sh <folder> [run...]   # every runs/*.cfg of tla/<folder>, or those named
#
# Each config's first line says what TLC must find: `\* expect: pass` (no
# violation, properties hold) or `\* expect: violation` (a control: the
# guard it removes is what the property rests on). A run that does not end
# as expected fails the script. TLC_WORKERS (default auto) and TLC_HEAP
# (default 3g) tune TLC; TLC_TIMEOUT (default 30m) bounds a run.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
version=1.7.4
sha=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
image=eclipse-temurin:21-jre

folder="${1:?usage: tla/run.sh <folder> [run...]}"
shift
dir="$here/$folder"
spec=$(cd "$dir" && ls *.tla | head -1)

jar="$here/.tools/tla2tools-$version.jar"
if [[ ! -f "$jar" ]] || ! echo "$sha  $jar" | sha256sum -c --quiet 2>/dev/null; then
	mkdir -p "$here/.tools"
	curl -sSfL -o "$jar.part" "https://github.com/tlaplus/tlaplus/releases/download/v$version/tla2tools.jar"
	echo "$sha  $jar.part" | sha256sum -c --quiet
	mv "$jar.part" "$jar"
fi

runs=("$@")
if [[ ${#runs[@]} -eq 0 ]]; then
	for f in "$dir"/runs/*.cfg; do runs+=("$(basename "$f" .cfg)"); done
fi

failed=0
for run in "${runs[@]}"; do
	cfg="$dir/runs/$run.cfg"
	expect=$(head -1 "$cfg" | sed -n 's/^\\\* expect: //p')
	out="$dir/runs/$run.out"
	start=$(date +%s)
	set +e
	timeout "${TLC_TIMEOUT:-30m}" docker run --rm -v "$dir:/spec" -v "$jar:/tla2tools.jar:ro" -w /spec "$image" \
		java -XX:+UseParallelGC -Xmx"${TLC_HEAP:-3g}" -cp /tla2tools.jar tlc2.TLC \
		-workers "${TLC_WORKERS:-auto}" -deadlock -cleanup -metadir /tmp/tlc \
		-config "runs/$run.cfg" "$spec" >"$out" 2>&1
	code=$?
	set -e
	secs=$(($(date +%s) - start))
	states=$(grep -oE '[0-9,]+ distinct states found' "$out" | tail -1 | cut -d' ' -f1)
	if [[ $code -eq 124 ]]; then
		got=inconclusive
	elif grep -qE 'is violated|Temporal properties were violated' "$out"; then
		got=violation
	elif grep -q 'Model checking completed. No error has been found' "$out"; then
		got=pass
	else
		got=error
	fi
	verdict=ok
	[[ "$got" == "$expect" ]] || { verdict=FAIL; failed=1; }
	printf '%-5s %-14s expected %-9s got %-12s %s states, %ss\n' "$verdict" "$run" "$expect" "$got" "${states:-?}" "$secs"
done
exit $failed
