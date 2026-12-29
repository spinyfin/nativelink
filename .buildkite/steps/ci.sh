#!/usr/bin/env bash
# Unsigned fork verification. Run from the repository root with linux or darwin.
set -euo pipefail

platform="${1:-}"
case "$platform:$(uname -s)" in
  linux:Linux|darwin:Darwin) ;;
  *) echo "usage: ci.sh linux|darwin (must match the host)" >&2; exit 2 ;;
esac

startup=(--max_idle_secs=300)
cache=()
if [[ "${BUILDKITE:-false}" == true ]]; then
  case "$platform" in
    linux)
      cache_root=/mnt/ssd/bazel
      startup+=(--output_user_root=/mnt/ssd/bazel/output_base)
      ;;
    darwin)
      cache_root=/Volumes/ssd/bazel
      startup+=(--output_user_root=/private/var/tmp/bazel_darwin_ci_output_base)
      ;;
  esac
  [[ -d "$cache_root" ]] || {
    echo "Missing agent SSD cache directory: $cache_root" >&2
    exit 1
  }
  cache+=("--repository_cache=$cache_root/repo_cache" "--disk_cache=$cache_root/disk_cache")
fi

# The workspace rc supplies rustfmt/clippy aspects; request their output groups
# for the binary build as well as tests. No mono rc, remote execution, or secrets.
flags=(-c opt --extra_toolchains=@rust_toolchains//:all
  --output_groups=+rustfmt_checks,+clippy_checks)
bazel "${startup[@]}" build "${flags[@]}" ${cache[@]+"${cache[@]}"} //:nativelink

if [[ "$platform" == linux ]]; then
  # Keep this list aligned with mono build-worker.sh hub-Linux release gates.
  tests=(
    //:nativelink_test
    //nativelink-service:integration_tests/bytestream_server_test_test
    //nativelink-service:integration_tests/cas_server_test_test
    //nativelink-config:integration_tests/json5_test_test
    //nativelink-config:unit_test
    //nativelink-store:integration_tests/size_partitioning_store_test_test
    //nativelink-store:integration_tests/shard_store_test_test
    //nativelink-store:integration_tests/grpc_store_test_test
    //nativelink-store:integration_tests/grpc_wire_test_test
    //nativelink-store:integration_tests/zstd_store_test_test
    //nativelink-store:integration_tests/compression_store_test_test
    //nativelink-store:unit_test
    //nativelink-util:integration_tests/store_trait_test_test
    //nativelink-util:integration_tests/metrics_test_test
    //nativelink-util:integration_tests/workload_metrics_test_test
    //nativelink-util:integration_tests/workload_admission_test_test
    //nativelink-scheduler:integration_tests/workload_completion_test_test
    //nativelink-scheduler:integration_tests/execution_active_count_test_test
    //nativelink-scheduler:integration_tests/simple_scheduler_state_manager_test_test
    //nativelink-scheduler:integration_tests/redis_store_awaited_action_db_test_test
    //nativelink-scheduler:integration_tests/spot_spillover_test_test
    //nativelink-scheduler:integration_tests/worker_running_operations_report_test_test
    //nativelink-service:integration_tests/ac_server_test_test
    //nativelink-service:integration_tests/ac_server_workload_metrics_test_test
    //nativelink-util:integration_tests/cache_size_metrics_test_test
    //nativelink-util:integration_tests/evicting_map_test_test
    //nativelink-store:integration_tests/cache_metrics_store_test_test
    //nativelink-store:integration_tests/cache_metrics_remove_metrics_test_test
    //nativelink-store:integration_tests/cache_events_test_test
    //nativelink-store:integration_tests/filesystem_store_test_test
    //nativelink-store:integration_tests/completeness_checking_store_test_test
    //nativelink-service:integration_tests/hub_cpu_default_test_test
    //nativelink-service:integration_tests/hub_store_lookups_test_test
    //nativelink-service:integration_tests/spot_spillover_execution_test_test
    //nativelink-store:integration_tests/filesystem_store_startup_test_test
    //:nativelink_signal_test
    //:nativelink_required_volume_test
    //nativelink-util:integration_tests/required_volume_test_test
  )
  bazel "${startup[@]}" test "${flags[@]}" ${cache[@]+"${cache[@]}"} "${tests[@]}"
  # The release gates worker staging/recovery separately on Linux because
  # process-control tests require privileges unavailable in CI sandboxes.
  bazel "${startup[@]}" test "${flags[@]}" ${cache[@]+"${cache[@]}"} \
    //nativelink-worker:integration_tests/running_actions_manager_test_test \
    --test_arg=download_to_directory --test_arg=variant --test_arg=forget_if_missing
else
  bazel "${startup[@]}" test "${flags[@]}" ${cache[@]+"${cache[@]}"} \
    //:nativelink_test //:nativelink_signal_test \
    //:nativelink_required_volume_test \
    //nativelink-config:integration_tests/json5_test_test \
    //nativelink-scheduler:integration_tests/redis_store_awaited_action_db_test_test \
    //nativelink-scheduler:integration_tests/spot_spillover_test_test \
    //nativelink-service:integration_tests/hub_cpu_default_test_test \
    //nativelink-service:integration_tests/spot_spillover_execution_test_test \
    //nativelink-util:integration //nativelink-worker:integration
fi
