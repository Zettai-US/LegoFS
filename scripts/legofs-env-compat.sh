# shellcheck shell=bash
# Sourced by LegoFS scripts: exports each legacy BADFS_<suffix> environment
# variable as LEGOFS_<suffix> unless the LEGOFS_ name is already set.

legofs_import_legacy_env() {
    local legacy current
    while IFS= read -r legacy; do
        current="LEGOFS_${legacy#BADFS_}"
        [[ -v "$current" ]] && continue
        export "$current=$(printenv "$legacy")"
    done < <(compgen -e -X '!BADFS_*')
}

legofs_import_legacy_env
