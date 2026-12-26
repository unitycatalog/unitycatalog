#!/usr/bin/env bash
#

# A library to simplify using the SBT launcher from other packages.
# Note: This should be used by tools like giter8/conscript etc.

# TODO - Should we merge the main SBT script with this library?

if test -z "$HOME"; then
  declare -r script_dir="$(dirname "$script_path")"
else
  declare -r script_dir="$HOME/.sbt"
fi

declare -a residual_args
declare -a java_args
declare -a scalac_args
declare -a sbt_commands
declare -a maven_profiles

if test -x "$JAVA_HOME/bin/java"; then
    echo -e "Using $JAVA_HOME as default JAVA_HOME."
    echo "Note, this will be overridden by -java-home if it is set."
    declare java_cmd="$JAVA_HOME/bin/java"
else
    declare java_cmd=java
fi

echoerr () {
  echo 1>&2 "$@"
}
vlog () {
  [[ $verbose || $debug ]] && echoerr "$@"
}
dlog () {
  [[ $debug ]] && echoerr "$@"
}

# The known-good SHA-256 of each sbt-launch jar this script is allowed to run, keyed by
# sbt.version. Recorded by downloading the jar from Maven Central and checking it against the
# .sha1 Maven Central publishes alongside it, then hashing the same (verified) bytes with SHA-256.
# An sbt upgrade (project/build.properties) must add a matching entry here in the same change, or
# every build/sbt invocation fails closed instead of running an unverified launcher.
sbt_launch_sha256 () {
  case "$1" in
    1.13.1) echo "b73aabc037a4b6e06b5d07d36edd026a97c3ac11c2f7e0d6f581d8efa47472e8" ;;
    *) echo "" ;;
  esac
}

# Prints the SHA-256 of $1 as a lowercase hex string, using whichever of sha256sum (Linux) or
# shasum -a 256 (macOS) is on PATH. acquire_sbt_jar checks up front that one of them exists, so
# this only returns non-zero here as a last-resort guard, without repeating that message.
sha256_of () {
  if command -v sha256sum > /dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum > /dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    return 1
  fi
}

# Compares the SHA-256 of $1 against the expected hash $2. Returns 0 on a match. On a mismatch,
# prints the expected and actual hashes and returns 1; the caller decides what to do with $1.
checksum_matches () {
  local file="$1"
  local expected_sha256="$2"
  local actual_sha256
  actual_sha256="$(sha256_of "$file")"
  if [[ "$actual_sha256" == "$expected_sha256" ]]; then
    return 0
  fi
  echoerr "sbt launcher checksum mismatch for $file"
  echoerr "  expected sha256: $expected_sha256"
  echoerr "  actual sha256:   $actual_sha256"
  return 1
}

# Downloads $1 to a unique temporary file beside $2, verifies it against expected SHA-256 $3,
# and atomically renames it into place on a match. Each invocation gets its own file so
# concurrent launches in the same checkout cannot overwrite each other's download before move.
# Deletes the temporary file and returns 1 on download, verification, or move failure. A run
# killed mid-download leaves its own ${jar_dest}.part.XXXXXX behind; it is gitignored and never
# run, and is not swept here because it may be another run's live download.
download_sbt_jar () {
  local url="$1"
  local jar_dest="$2"
  local expected_sha256="$3"
  local jar_dl
  local -a download
  if command -v curl > /dev/null 2>&1; then
    download=(curl --fail --location --silent)
  elif command -v wget > /dev/null 2>&1; then
    download=(wget --quiet -O -)
  else
    printf "You do not have curl or wget installed, please install sbt manually from https://www.scala-sbt.org/\n"
    exit 255
  fi

  jar_dl=$(mktemp "${jar_dest}.part.XXXXXX") || return 1
  # mktemp creates the file 0600; the launcher is public, so keep it readable to other users of
  # a shared checkout.
  if "${download[@]}" "$url" > "$jar_dl" && chmod a+r "$jar_dl" &&
      checksum_matches "$jar_dl" "$expected_sha256" && mv -f "$jar_dl" "$jar_dest"; then
    return 0
  fi
  rm -f "$jar_dl"
  return 1
}

acquire_sbt_jar () {
  SBT_VERSION=`awk -F "=" '/sbt\.version/ {print $2}' ./project/build.properties`

  SBT_LAUNCH_SHA256="$(sbt_launch_sha256 "${SBT_VERSION}")"
  if [[ -z "${SBT_LAUNCH_SHA256}" ]]; then
    echoerr "No known-good SHA-256 is recorded for sbt-launch ${SBT_VERSION} in sbt_launch_sha256()."
    echoerr "Add one in build/sbt-launch-lib.bash (verified against the .sha1 Maven Central publishes) when bumping sbt.version."
    exit 1
  fi
  if ! command -v sha256sum > /dev/null 2>&1 && ! command -v shasum > /dev/null 2>&1; then
    echoerr "Neither sha256sum nor shasum is available to verify the sbt launcher checksum."
    exit 1
  fi

  # Download sbt from mirror URL if the environment variable is provided
  if [[ "${SBT_VERSION}" == "0.13.18" ]] && [[ -n "${SBT_MIRROR_JAR_URL}" ]]; then
    URL1="${SBT_MIRROR_JAR_URL}"
  elif [[ "${SBT_VERSION}" == "1.5.5" ]] && [[ -n "${SBT_1_5_5_MIRROR_JAR_URL}" ]]; then
    URL1="${SBT_1_5_5_MIRROR_JAR_URL}"
  else
    URL1=${DEFAULT_ARTIFACT_REPOSITORY:-${MAVEN_PROXY_URL:-https://maven-central.storage-download.googleapis.com/maven2}}/org/scala-sbt/sbt-launch/${SBT_VERSION}/sbt-launch-${SBT_VERSION}.jar
  fi
  BACKUP_URL="https://repo1.maven.org/maven2/org/scala-sbt/sbt-launch/${SBT_VERSION}/sbt-launch-${SBT_VERSION}.jar"

  JAR=build/sbt-launch-${SBT_VERSION}.jar
  sbt_jar=$JAR

  if [[ -f "$sbt_jar" ]] && ! checksum_matches "$sbt_jar" "${SBT_LAUNCH_SHA256}"; then
    # A jar already on disk may have been swapped or corrupted after download, so it is
    # re-verified on every run.
    echoerr "Cached sbt launcher ${sbt_jar} does not match the expected checksum; re-downloading."
    rm -f "$sbt_jar" || {
      echoerr "Could not remove the cached sbt launcher ${sbt_jar}; refusing to run it unverified."
      exit 1
    }
  fi

  if [[ ! -f "$sbt_jar" ]]; then
    printf 'Attempting to fetch sbt from %s\n' "${URL1}"
    download_sbt_jar "${URL1}" "${JAR}" "${SBT_LAUNCH_SHA256}"
    if [ ! -f "${JAR}" ]; then
      # Primary download failed (or failed checksum verification), retry from Maven Central directly
      printf 'Could not fetch a verified sbt launcher from %s. Retrying from %s\n' "${URL1}" "${BACKUP_URL}"
      download_sbt_jar "${BACKUP_URL}" "${JAR}" "${SBT_LAUNCH_SHA256}"
    fi
    if [ ! -f "${JAR}" ]; then
      # Both downloads failed, or neither one passed checksum verification
      printf 'Our attempt to download and verify sbt locally to %s failed. Please install sbt manually from https://www.scala-sbt.org/\n' "${JAR}"
      exit 255
    fi
    printf 'Launching sbt from %s\n' "${JAR}"
  fi
}

execRunner () {
  # print the arguments one to a line, quoting any containing spaces
  [[ $verbose || $debug ]] && echo "# Executing command line:" && {
    for arg; do
      if printf "%s\n" "$arg" | grep -q ' '; then
        printf "\"%s\"\n" "$arg"
      else
        printf "%s\n" "$arg"
      fi
    done
    echo ""
  }

  "$@"
}

addJava () {
  dlog "[addJava] arg = '$1'"
  [[ -z "$1" ]] && return 0
  java_args=( "${java_args[@]}" "$1" )
}

enableProfile () {
  dlog "[enableProfile] arg = '$1'"
  maven_profiles=( "${maven_profiles[@]}" "$1" )
  export SBT_MAVEN_PROFILES="${maven_profiles[@]}"
}

addSbt () {
  dlog "[addSbt] arg = '$1'"
  sbt_commands=( "${sbt_commands[@]}" "$1" )
}
addResidual () {
  dlog "[residual] arg = '$1'"
  residual_args=( "${residual_args[@]}" "$1" )
}
addDebugger () {
  addJava "-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=$1"
}

# a ham-fisted attempt to move some memory settings in concert
# so they need not be dicked around with individually.
get_mem_opts () {
  local mem=${1:-1000}
  local perm=$(( $mem / 4 ))
  (( $perm > 256 )) || perm=256
  (( $perm < 4096 )) || perm=4096
  local codecache=$(( $perm / 2 ))

  echo "-Xms${mem}m -Xmx${mem}m -XX:ReservedCodeCacheSize=${codecache}m"
}

require_arg () {
  local type="$1"
  local opt="$2"
  local arg="$3"
  if [[ -z "$arg" ]] || [[ "${arg:0:1}" == "-" ]]; then
    echo "$opt requires <$type> argument" 1>&2
    exit 1
  fi
}

is_function_defined() {
  declare -f "$1" > /dev/null
}

process_args () {
  while [[ $# -gt 0 ]]; do
    case "$1" in
       -h|-help) usage; exit 1 ;;
    -v|-verbose) verbose=1 && shift ;;
      -d|-debug) debug=1 && shift ;;

           -ivy) require_arg path "$1" "$2" && addJava "-Dsbt.ivy.home=$2" && shift 2 ;;
           -mem) require_arg integer "$1" "$2" && sbt_mem="$2" && shift 2 ;;
     -jvm-debug) require_arg port "$1" "$2" && addDebugger $2 && shift 2 ;;
         -batch) exec </dev/null && shift ;;

       -sbt-jar) require_arg path "$1" "$2" && sbt_jar="$2" && shift 2 ;;
   -sbt-version) require_arg version "$1" "$2" && sbt_version="$2" && shift 2 ;;
     -java-home) require_arg path "$1" "$2" && java_cmd="$2/bin/java" && export JAVA_HOME=$2 && shift 2 ;;

            -D*) addJava "$1" && shift ;;
            -J*) addJava "${1:2}" && shift ;;
            -P*) enableProfile "$1" && shift ;;
              *) addResidual "$1" && shift ;;
    esac
  done

  is_function_defined process_my_args && {
    myargs=("${residual_args[@]}")
    residual_args=()
    process_my_args "${myargs[@]}"
  }
}

run() {
  [[ -f "${sbt_jar:-}" ]] || sbt_jar=""

  # process the combined args, then reset "$@" to the residuals
  process_args "$@"
  set -- "${residual_args[@]}"
  argumentCount=$#

  # Parse args first so an explicit -sbt-jar skips the default launcher's download and checksum
  # checks, and -help or a malformed flag fails before any download.
  [[ -n "$sbt_jar" ]] || acquire_sbt_jar "$sbt_version" || {
    # still no jar? uh-oh.
    echo "Download failed. Obtain the sbt-launch.jar manually and place it at $sbt_jar"
    exit 1
  }

  # run sbt
  execRunner "$java_cmd" \
    ${SBT_OPTS:-$default_sbt_opts} \
    "${repository_opts[@]}" \
    $(get_mem_opts $sbt_mem) \
    ${java_opts} \
    "${java_args[@]}" \
    -jar "$sbt_jar" \
    "${sbt_commands[@]}" \
    "${residual_args[@]}"
}
