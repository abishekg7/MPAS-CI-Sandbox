#!/bin/bash
# Validate MPAS build options given as "KEY=VALUE ..." and split them into the
# inputs of .github/actions/build-mpas. Single source of truth for which make
# options CI accepts: used by the /ci PR-comment trigger and by the reusable
# workflows' config jobs.
#
#   build-options.sh [--core LIST] [--precision LIST] [--deny KEYS] "<options>"
#
#   --core LIST       CORE values this workflow can run (comma list)
#   --precision LIST  PRECISION values this workflow can run (comma list)
#   --deny KEYS       keys the workflow sets itself (comma list)
#
# Prints GITHUB_OUTPUT lines on stdout:
#   core=<CORE or empty>  precision=<PRECISION or empty>
#   openacc=<true|false|empty>  use-pio=<true|false|empty>
#   make-options=<other KEY=VALUE pairs, space-separated>
# Errors go to stderr as ::error:: lines, exit status 1. Keys are
# case-insensitive; a later KEY overrides an earlier one.
#
# To accept a new option, add it to ALLOWED (value regex) below.
set -euo pipefail

main() {
  # KEY -> allowed values (anchored extended regex)
  local -A ALLOWED=(
    [CORE]='atmosphere|init_atmosphere|test|sw'
    [PRECISION]='single|double'
    [DEBUG]='true|false'
    [OPENMP]='true|false'
    [OPENACC]='true|false'
    [USE_PIO2]='true|false'
    [AUTOCLEAN]='true|false'
    [GEN_F90]='true|false'
  )
  local core_ok='' prec_ok='' deny='' opts='' tok key val err=0
  while (( $# )); do
    case $1 in
      --core)      core_ok=${2:?}; shift 2 ;;
      --precision) prec_ok=${2:?}; shift 2 ;;
      --deny)      deny=${2:?};    shift 2 ;;
      --)          shift; opts=${*}; break ;;
      -*)          echo "::error::build-options.sh: unknown flag $1" >&2; return 1 ;;
      *)           opts=${*}; break ;;
    esac
  done

  local -A SET=()
  local -a ORDER=() TOKS=()
  read -ra TOKS <<<"$opts"   # no globbing, unlike an unquoted $opts
  for tok in "${TOKS[@]}"; do
    if [[ ! $tok =~ ^([A-Za-z][A-Za-z0-9_]*)=(.*)$ ]]; then
      echo "::error::build option '$tok' is not KEY=VALUE" >&2; err=1; continue
    fi
    key=${BASH_REMATCH[1]^^}; val=${BASH_REMATCH[2],,}
    if [[ -z ${ALLOWED[$key]:-} ]]; then
      echo "::error::build option $key is not supported (supported: $(printf '%s\n' "${!ALLOWED[@]}" | sort | paste -sd' '))" >&2
      err=1; continue
    fi
    if [[ ! $val =~ ^(${ALLOWED[$key]})$ ]]; then
      echo "::error::$key=$val: value must be one of ${ALLOWED[$key]//|/, }" >&2; err=1; continue
    fi
    if [[ ,$deny, == *,$key,* ]]; then
      echo "::error::$key is set by this workflow and cannot be overridden" >&2; err=1; continue
    fi
    [[ -n ${SET[$key]+x} ]] || ORDER+=("$key")
    SET[$key]=$val
  done

  if [[ -n $core_ok && -n ${SET[CORE]:-} && ,$core_ok, != *,${SET[CORE]},* ]]; then
    echo "::error::CORE=${SET[CORE]}: this workflow runs only CORE=${core_ok//,/ or }" >&2; err=1
  fi
  if [[ -n $prec_ok && -n ${SET[PRECISION]:-} && ,$prec_ok, != *,${SET[PRECISION]},* ]]; then
    echo "::error::PRECISION=${SET[PRECISION]}: this workflow runs only PRECISION=${prec_ok//,/ or }" >&2; err=1
  fi
  (( err == 0 )) || return 1

  local make=''
  for key in "${ORDER[@]}"; do
    case $key in
      CORE|PRECISION|OPENACC|USE_PIO2) ;;
      *) make+="${make:+ }$key=${SET[$key]}" ;;
    esac
  done
  echo "core=${SET[CORE]:-}"
  echo "precision=${SET[PRECISION]:-}"
  echo "openacc=${SET[OPENACC]:-}"
  echo "use-pio=${SET[USE_PIO2]:-}"
  echo "make-options=$make"
}

main "$@"
