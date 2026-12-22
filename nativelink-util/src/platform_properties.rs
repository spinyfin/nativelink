// Copyright 2024 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Cow;
use std::collections::HashMap;

use nativelink_metric::{
    MetricFieldData, MetricKind, MetricPublishKnownKindData, MetricsComponent, publish,
};
use nativelink_proto::build::bazel::remote::execution::v2::Platform as ProtoPlatform;
use nativelink_proto::build::bazel::remote::execution::v2::platform::Property as ProtoProperty;
use serde::{Deserialize, Serialize};
use tracing::info;

/// Scheduler-internal property derived strictly from Bazel `RequestMetadata`
/// (`action_mnemonic == "TestRunner"`) and `OSFamily=linux` in
/// `ExecutionServer::build_action_info`. Never trusted from caller platform
/// properties, configuration rewrites, or worker advertisements.
pub const SPOT_ELIGIBLE_PROPERTY: &str = "spot_eligible";
pub const SPOT_ELIGIBLE_VALUE: &str = "1";

/// Exact property advertised with value `"1"` on static workers only so
/// non-eligible work (and all work when spillover is disabled in config)
/// never matches Spot workers.
pub const LOCAL_ONLY_PROPERTY: &str = "local_only";
pub const LOCAL_ONLY_VALUE: &str = "1";

/// Explicit worker tier classification property (`"local"` or `"spot"`).
pub const WORKER_TIER_PROPERTY: &str = "worker_tier";
pub const WORKER_TIER_LOCAL: &str = "local";
pub const WORKER_TIER_SPOT: &str = "spot";

/// Explicit configured worker host identity property (for example
/// `"az-spot-1"` or `"az-spot-2"`).
pub const WORKER_HOST_PROPERTY: &str = "worker-host";

/// Operating-system family platform property (`"linux"` or `"macos"`).
pub const OS_FAMILY_PROPERTY: &str = "OSFamily";
pub const OS_FAMILY_LINUX: &str = "linux";

/// Bazel `RequestMetadata.action_mnemonic` value for test execution spawns.
pub const BAZEL_TEST_RUNNER_MNEMONIC: &str = "TestRunner";

/// Whether raw action platform properties carry canonical scheduler-derived
/// Spot eligibility without local or tier overrides.
#[must_use]
pub fn action_has_canonical_spot_eligibility(properties: &HashMap<String, String>) -> bool {
    properties
        .get(SPOT_ELIGIBLE_PROPERTY)
        .is_some_and(|v| v == SPOT_ELIGIBLE_VALUE)
        && properties
            .get(OS_FAMILY_PROPERTY)
            .is_some_and(|v| v == OS_FAMILY_LINUX)
        && !properties.contains_key(LOCAL_ONLY_PROPERTY)
        && !properties.contains_key(WORKER_TIER_PROPERTY)
}

/// Conservatively restrict a shared in-flight action's properties so an
/// ineligible joiner cannot inherit Spot admission. Digest / AC keys are
/// unchanged; only scheduler-internal routing properties move.
#[must_use]
pub fn restrict_joined_spot_admission(
    existing: &HashMap<String, String>,
    joiner: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut merged = existing.clone();
    if !action_has_canonical_spot_eligibility(joiner) {
        merged.remove(SPOT_ELIGIBLE_PROPERTY);
        if joiner
            .get(LOCAL_ONLY_PROPERTY)
            .is_some_and(|v| v == LOCAL_ONLY_VALUE)
        {
            merged.insert(
                LOCAL_ONLY_PROPERTY.to_string(),
                LOCAL_ONLY_VALUE.to_string(),
            );
        }
    }
    merged
}

/// An ineligible joiner cannot attach to an operation already executing
/// with Spot eligibility (it may already be running on a Spot worker).
#[must_use]
pub fn joined_spot_admission_conflicts_with_executing(
    existing: &HashMap<String, String>,
    existing_is_executing: bool,
    joiner: &HashMap<String, String>,
) -> bool {
    existing_is_executing
        && action_has_canonical_spot_eligibility(existing)
        && !action_has_canonical_spot_eligibility(joiner)
}

/// `PlatformProperties` helps manage the configuration of platform properties to
/// keys and types. The scheduler uses these properties to decide what jobs
/// can be assigned to different workers. For example, if a job states it needs
/// a specific key, it will never be run on a worker that does not have at least
/// all the platform property keys configured on the worker.
///
/// Additional rules may be applied based on `PlatformPropertyValue`.
#[derive(Eq, PartialEq, Clone, Debug, Default, Serialize, Deserialize, MetricsComponent)]
pub struct PlatformProperties {
    #[metric]
    pub properties: HashMap<String, PlatformPropertyValue>,
}

impl PlatformProperties {
    #[must_use]
    pub const fn new(map: HashMap<String, PlatformPropertyValue>) -> Self {
        Self { properties: map }
    }

    /// Determines if the worker's `PlatformProperties` is satisfied by this struct.
    #[must_use]
    pub fn is_satisfied_by(&self, worker_properties: &Self, full_worker_logging: bool) -> bool {
        for (property, check_value) in &self.properties {
            if let PlatformPropertyValue::Ignore(_) = check_value {
                continue; // always matches
            }
            if let Some(worker_value) = worker_properties.properties.get(property) {
                if !check_value.is_satisfied_by(worker_value) {
                    if full_worker_logging {
                        match check_value {
                            PlatformPropertyValue::Minimum(_) => {
                                info!(
                                    "Property mismatch on worker property {property}. {worker_value:?} < {check_value:?}"
                                );
                            }
                            _ => {
                                info!(
                                    "Property mismatch on worker property {property}. {worker_value:?} != {check_value:?}"
                                );
                            }
                        }
                    }
                    return false;
                }
            } else {
                // Unknown properties only restrict workers that declare the key.
                if let PlatformPropertyValue::Unknown(_) = check_value {
                    continue;
                }
                if full_worker_logging {
                    info!("Property missing on worker property {property}");
                }
                return false;
            }
        }
        true
    }
}

impl From<ProtoPlatform> for PlatformProperties {
    fn from(platform: ProtoPlatform) -> Self {
        let mut properties = HashMap::with_capacity(platform.properties.len());
        for property in platform.properties {
            properties.insert(
                property.name,
                PlatformPropertyValue::Unknown(property.value),
            );
        }
        Self { properties }
    }
}

impl From<&PlatformProperties> for ProtoPlatform {
    fn from(val: &PlatformProperties) -> Self {
        let mut properties = val
            .properties
            .iter()
            .map(|(name, value)| ProtoProperty {
                name: name.clone(),
                value: value.as_str().to_string(),
            })
            .collect::<Vec<_>>();
        properties.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Self { properties }
    }
}

/// Holds the associated value of the key and type.
///
/// Exact    - Means the worker must have this exact value.
/// Minimum  - Means that workers must have at least this number available. When
///            a worker executes a task that has this value, the worker will have
///            this value subtracted from the available resources of the worker.
/// Priority - Means the worker is given this information, but does not restrict
///            what workers can take this value. However, the worker must have the
///            associated key present to be matched.
///            TODO(palfrey) In the future this will be used by the scheduler and
///            worker to cause the scheduler to prefer certain workers over others,
///            but not restrict them based on these values.
/// Ignore   - Jobs can request this key, but workers do not have to have it. This allows
///            for example the `InputRootAbsolutePath` case for chromium builds, where we can safely
///            ignore it without having to change the worker configs.
/// Unknown  - The key was not declared in the scheduler's configuration. Workers
///            that declare the key must match the value exactly, workers that do
///            not declare the key are not restricted by it.
#[derive(Eq, PartialEq, Hash, Clone, Ord, PartialOrd, Debug, Serialize, Deserialize)]
pub enum PlatformPropertyValue {
    Exact(String),
    Minimum(u64),
    Priority(String),
    Ignore(String),
    Unknown(String),
}

impl PlatformPropertyValue {
    /// Same as `PlatformProperties::is_satisfied_by`, but on an individual value.
    #[must_use]
    pub fn is_satisfied_by(&self, worker_value: &Self) -> bool {
        if self == worker_value {
            return true;
        }
        match self {
            Self::Minimum(v) => {
                if let Self::Minimum(worker_v) = worker_value {
                    return worker_v >= v;
                }
                false
            }
            // Priority is used to pass info to the worker and not restrict which
            // workers can be selected, but might be used to prefer certain workers
            // over others.
            Self::Priority(_) | Self::Ignore(_) => true,
            // Unknown properties are not typed by the scheduler config, so
            // compare by value regardless of the worker's variant.
            Self::Unknown(value) => worker_value.as_str() == value.as_str(),
            // Success exact case is handled above.
            Self::Exact(_) => false,
        }
    }

    pub fn as_str(&self) -> Cow<'_, str> {
        match self {
            Self::Exact(value)
            | Self::Priority(value)
            | Self::Unknown(value)
            | Self::Ignore(value) => Cow::Borrowed(value),
            Self::Minimum(value) => Cow::Owned(value.to_string()),
        }
    }
}

impl MetricsComponent for PlatformPropertyValue {
    fn publish(
        &self,
        kind: MetricKind,
        field_metadata: MetricFieldData,
    ) -> Result<MetricPublishKnownKindData, nativelink_metric::Error> {
        let name = field_metadata.name.into_owned();
        let help = field_metadata.help.as_ref();
        match self {
            Self::Exact(v) => publish!(name, v, kind, help, "exact"),
            Self::Minimum(v) => publish!(name, v, kind, help, "minimum"),
            Self::Priority(v) => publish!(name, v, kind, help, "priority"),
            Self::Ignore(v) => publish!(name, v, kind, help, "ignore"),
            Self::Unknown(v) => publish!(name, v, kind, help, "unknown"),
        }

        Ok(MetricPublishKnownKindData::Component)
    }
}
