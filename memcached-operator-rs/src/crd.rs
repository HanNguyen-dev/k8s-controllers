//! The `Memcached` custom resource (cache.my.domain/v1alpha1).
//!
//! Mirrors `memcached-operator/api/v1alpha1/memcached_types.go`.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// MemcachedSpec defines the desired state of Memcached.
#[derive(CustomResource, Deserialize, Serialize, Clone, Debug, Default, JsonSchema)]
#[kube(
    group = "cache.my.domain",
    version = "v1alpha1",
    kind = "Memcached",
    plural = "memcacheds",
    namespaced,
    status = "MemcachedStatus",
    shortname = "mc",
    printcolumn = r#"{"name":"Size","type":"integer","jsonPath":".spec.size"}"#,
    printcolumn = r#"{"name":"Available","type":"string","jsonPath":".status.conditions[?(@.type==\"Available\")].status"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
pub struct MemcachedSpec {
    /// Size is the number of Memcached instances (replicas) to run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 3))]
    pub size: Option<i32>,
}

/// MemcachedStatus defines the observed state of Memcached.
#[derive(Deserialize, Serialize, Clone, Debug, Default, PartialEq, Eq, JsonSchema)]
pub struct MemcachedStatus {
    /// Conditions follow the standard Kubernetes `metav1.Condition` shape.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

/// Same fields as `metav1.Condition`. Defined locally because the
/// k8s-openapi type does not implement `JsonSchema`.
#[derive(Deserialize, Serialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Condition {
    #[serde(rename = "type")]
    pub type_: String,
    /// One of True, False, Unknown.
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// RFC 3339 timestamp of the last status change.
    pub last_transition_time: String,
    pub reason: String,
    pub message: String,
}

impl MemcachedStatus {
    /// Port of `meta.SetStatusCondition`: upsert by type and bump
    /// `lastTransitionTime` only when the status value actually changes.
    pub fn set_condition(&mut self, mut new: Condition) {
        match self.conditions.iter_mut().find(|c| c.type_ == new.type_) {
            Some(existing) => {
                if existing.status != new.status {
                    existing.status = new.status;
                    existing.last_transition_time = new.last_transition_time;
                }
                existing.reason = new.reason;
                existing.message = new.message;
                existing.observed_generation = new.observed_generation;
            }
            None => {
                if new.last_transition_time.is_empty() {
                    new.last_transition_time = now();
                }
                self.conditions.push(new);
            }
        }
    }
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cond(status: &str, ts: &str) -> Condition {
        Condition {
            type_: "Available".into(),
            status: status.into(),
            observed_generation: None,
            last_transition_time: ts.into(),
            reason: "R".into(),
            message: "m".into(),
        }
    }

    #[test]
    fn set_condition_keeps_transition_time_when_status_unchanged() {
        let mut s = MemcachedStatus::default();
        s.set_condition(cond("True", "t1"));
        s.set_condition(cond("True", "t2"));
        assert_eq!(s.conditions.len(), 1);
        assert_eq!(s.conditions[0].last_transition_time, "t1");
        s.set_condition(cond("False", "t3"));
        assert_eq!(s.conditions[0].last_transition_time, "t3");
        assert_eq!(s.conditions[0].status, "False");
    }

    #[test]
    fn crd_has_size_bounds() {
        use kube::CustomResourceExt;
        let yaml = serde_yaml::to_string(&Memcached::crd()).unwrap();
        assert!(yaml.contains("minimum: 1"), "{yaml}");
        assert!(yaml.contains("maximum: 3"), "{yaml}");
    }
}
