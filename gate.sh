#!/usr/bin/env bash
# Runs every check, keeps going after a failure, prints one PASS or FAIL line
# per step and exits non-zero if any step failed.
set -uo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="${PWD}/src"
log_dir="$(mktemp -d)"
failed=0

step() {
    local name="$1"
    shift
    if "$@" >"${log_dir}/${name}.log" 2>&1; then
        echo "PASS ${name}"
    else
        echo "FAIL ${name} (log: ${log_dir}/${name}.log)"
        failed=1
    fi
}

tracked_text_files() {
    find . -type f \( -name '*.py' -o -name '*.md' -o -name '*.html' -o -name '*.toml' \
        -o -name '*.json' -o -name '*.jsonl' -o -name '*.sh' -o -name '*.csv' \
        -o -name '.gitignore' \) -not -path './.git/*' -not -path './.venv/*' \
        -not -path './runs/*' -not -path './build/*' -not -path './dist/*' \
        -not -path '*/__pycache__/*' -not -path '*.egg-info/*'
}

# grep exit codes: 0 match, 1 no match, anything else is an error. Each scan
# first proves it can see what it is looking for, so a broken scan fails.
scan() {
    local pattern="$1" control="$2" status
    local -a files
    mapfile -t files < <(tracked_text_files)
    [ "${#files[@]}" -ge 30 ] || { echo "file scan floor not reached: ${#files[@]}"; return 1; }
    printf '%s\n' "${control}" | LC_ALL=C.UTF-8 grep -qiP "${pattern}" \
        || { echo "positive control not detected"; return 1; }
    LC_ALL=C.UTF-8 grep -niIP "${pattern}" -- "${files[@]}"
    status=$?
    [ "${status}" -eq 1 ]
}

no_dashes() {
    scan '[\x{2013}\x{2014}]' "$(printf 'a\xe2\x80\x94b')"
}

no_banned_name() {
    local name
    # Built from bytes so the name itself never appears in this file.
    name="$(printf '\x63\x6c\x61\x75\x64\x65')"
    scan "${name}" "x${name}x" || return 1
    ! find . -iname "*${name}*" -not -path './.git/*' -not -path './.venv/*' | grep .
}

pip_audit_detects() {
    # Positive control: a pin with known advisories must be reported.
    local control="${log_dir}/control-requirements.txt"
    printf 'requests==2.25.0\n' >"${control}"
    local report
    report="$(pip-audit --no-deps --disable-pip -r "${control}" 2>&1)"
    grep -E 'PYSEC-|GHSA-' <<<"${report}"
}

step compile python -m compileall -q src tests
step ruff_check ruff check src tests
step ruff_format ruff format --check src tests
step mypy_strict mypy
step unit_tests python -m unittest discover -s tests
step pip_audit_detects pip_audit_detects
step pip_audit pip-audit --skip-editable
step no_dashes no_dashes
step no_banned_name no_banned_name
step demo python -m liquidity_mm demo --ticks 50 --out "${log_dir}/demo"
step legacy_replay python -m liquidity_mm --config examples/paper_config.json \
    replay --file examples/ticks.jsonl --out "${log_dir}/replay"
sample_output_current() {
    python -m liquidity_mm --config examples/paper_config.json demo --ticks 50 \
        --out "${log_dir}/sample" >/dev/null || return 1
    local file
    for file in report.json events.jsonl paper_fills.csv; do
        cmp "examples/sample_output/${file}" "${log_dir}/sample/${file}" || return 1
    done
}

step sample_output_current sample_output_current
step depth_replay python -m liquidity_mm --config examples/paper_config.json \
    replay --file examples/depth_scenario.jsonl --queue-model --out "${log_dir}/depth"

if [ "${failed}" -ne 0 ]; then
    echo "GATE FAIL"
    exit 1
fi
echo "GATE PASS"
