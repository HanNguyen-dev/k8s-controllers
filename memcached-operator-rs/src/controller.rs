//! Reconciler for `Memcached`. Port of
//! `memcached-operator/internal/controller/memcached_controller.go`.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use futures::StreamExt;
use k8s_openapi::{
    api::{
        apps::v1::{Deployment, DeploymentSpec},
        core::v1::{
            Capabilities, Container, ContainerPort, PodSecurityContext, PodSpec, PodTemplateSpec,
            SeccompProfile, SecurityContext,
        },
    },
    apimachinery::pkg::apis::meta::v1::LabelSelector,
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{ObjectMeta, Patch, PatchParams, PostParams},
    runtime::{Controller, controller::Action, watcher::Config},
};
use serde_json::json;
use tracing::{error, info, warn};

use crate::crd::{Condition, Memcached, MemcachedStatus, now};

const TYPE_AVAILABLE: &str = "Available";
const REASON_RECONCILING: &str = "Reconciling";
const CONTAINER_NAME: &str = "memcached";
const IMAGE: &str = "memcached:1.6.26-alpine3.19";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("kube API error: {0}")]
    Kube(#[from] kube::Error),
    #[error("Memcached {0} has no namespace")]
    MissingNamespace(String),
    #[error("failed to build Deployment for {0}")]
    BuildDeployment(String),
}

pub struct Ctx {
    pub client: Client,
}

/// Start the controller: watch Memcached CRs and the Deployments they own.
pub async fn run(client: Client) {
    let memcacheds = Api::<Memcached>::all(client.clone());
    let deployments = Api::<Deployment>::all(client.clone());

    Controller::new(memcacheds, Config::default())
        // The Go version only watches Memcached; also watching owned
        // Deployments lets us react immediately to drift/deletion.
        .owns(deployments, Config::default())
        .shutdown_on_signal()
        .run(reconcile, error_policy, Arc::new(Ctx { client }))
        .for_each(|res| async move {
            match res {
                Ok((obj, _)) => info!(name = %obj.name, ns = ?obj.namespace, "reconciled"),
                Err(e) => warn!(error = %e, "reconcile failed"),
            }
        })
        .await;
}

fn condition(status: &str, reason: &str, message: String, generation: Option<i64>) -> Condition {
    Condition {
        type_: TYPE_AVAILABLE.into(),
        status: status.into(),
        observed_generation: generation,
        last_transition_time: now(),
        reason: reason.into(),
        message,
    }
}

/// Write `status` via a merge patch on the status subresource. Merge patch
/// avoids the resourceVersion conflicts the Go version works around by re-fetching.
async fn patch_status(
    api: &Api<Memcached>,
    name: &str,
    status: &MemcachedStatus,
) -> Result<(), Error> {
    let patch = json!({ "status": status });
    api.patch_status(name, &PatchParams::default(), &Patch::Merge(&patch))
        .await?;
    Ok(())
}

pub async fn reconcile(mc: Arc<Memcached>, ctx: Arc<Ctx>) -> Result<Action, Error> {
    let name = mc.name_any();
    let ns = mc
        .namespace()
        .ok_or_else(|| Error::MissingNamespace(name.clone()))?;
    let generation = mc.metadata.generation;
    let mc_api = Api::<Memcached>::namespaced(ctx.client.clone(), &ns);
    let dep_api = Api::<Deployment>::namespaced(ctx.client.clone(), &ns);

    // The controller hands us objects from its cache, so a deleted CR simply
    // stops being reconciled (the Go "NotFound -> ignore" branch). Owned
    // Deployments are garbage collected through the owner reference.

    let mut status = mc.status.clone().unwrap_or_default();

    // Set status Unknown when no status is available yet.
    if status.conditions.is_empty() {
        status.set_condition(condition(
            "Unknown",
            REASON_RECONCILING,
            "Starting reconciliation".into(),
            generation,
        ));
        patch_status(&mc_api, &name, &status).await?;
    }

    let desired_replicas = mc.spec.size.unwrap_or(0);

    let Some(found) = dep_api.get_opt(&name).await? else {
        let dep = match deployment_for(&mc) {
            Some(d) => d,
            None => {
                error!(%name, "failed to define new Deployment resource for Memcached");
                status.set_condition(condition(
                    "False",
                    REASON_RECONCILING,
                    format!("Failed to create Deployment for the custom resource ({name})"),
                    generation,
                ));
                patch_status(&mc_api, &name, &status).await?;
                return Err(Error::BuildDeployment(name));
            }
        };
        info!(namespace = %ns, %name, "creating a new Deployment");
        dep_api.create(&PostParams::default(), &dep).await?;
        // Requeue to check on the Deployment and move forward.
        return Ok(Action::requeue(Duration::from_secs(60)));
    };

    // Ensure the Deployment size matches the spec.
    let current = found.spec.replicas;
    if current != Some(desired_replicas) {
        let patch = json!({ "spec": { "replicas": desired_replicas } });
        if let Err(e) = dep_api
            .patch(&name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
        {
            error!(namespace = %ns, %name, error = %e, "failed to update Deployment");
            status.set_condition(condition(
                "False",
                "Resizing",
                format!("Failed to update the size for the custom resource ({name}): ({e})"),
                generation,
            ));
            patch_status(&mc_api, &name, &status).await?;
            return Err(e.into());
        }
    }

    // Report success. (The Go tutorial stops at the resize; we close the loop
    // so `Available` doesn't stay Unknown forever.)
    status.set_condition(condition(
        "True",
        REASON_RECONCILING,
        format!("Deployment for custom resource ({name}) with {desired_replicas} replicas created successfully"),
        generation,
    ));
    // Skip the write when nothing changed, so our own status update
    // doesn't trigger an endless reconcile loop.
    if mc.status.as_ref() != Some(&status) {
        patch_status(&mc_api, &name, &status).await?;
    }

    Ok(Action::await_change())
}

pub fn error_policy(_mc: Arc<Memcached>, err: &Error, _ctx: Arc<Ctx>) -> Action {
    warn!(error = %err, "requeueing after error");
    Action::requeue(Duration::from_secs(5))
}

/// Port of `deploymentForMemcached`.
pub fn deployment_for(mc: &Memcached) -> Option<Deployment> {
    let labels: BTreeMap<String, String> = [
        (
            "app.kubernetes.io/name".to_string(),
            "memcached".to_string(),
        ),
        ("app.kubernetes.io/instance".to_string(), mc.name_any()),
        (
            "app.kubernetes.io/managed-by".to_string(),
            "memcached-operator-rs".to_string(),
        ),
    ]
    .into();

    Some(Deployment {
        metadata: ObjectMeta {
            name: Some(mc.name_any()),
            namespace: mc.namespace(),
            owner_references: Some(vec![mc.controller_owner_ref(&())?]),
            labels: Some(labels.clone()),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas: mc.spec.size,
            selector: LabelSelector {
                match_labels: Some(labels.clone()),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    security_context: Some(PodSecurityContext {
                        run_as_non_root: Some(true),
                        seccomp_profile: Some(SeccompProfile {
                            type_: "RuntimeDefault".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    containers: vec![Container {
                        name: CONTAINER_NAME.into(),
                        image: Some(IMAGE.into()),
                        image_pull_policy: Some("IfNotPresent".into()),
                        // Restricted pod security standard.
                        security_context: Some(SecurityContext {
                            run_as_non_root: Some(true),
                            run_as_user: Some(1001),
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }),
                        ports: Some(vec![ContainerPort {
                            container_port: 11211,
                            name: Some("memcached".into()),
                            ..Default::default()
                        }]),
                        command: Some(
                            ["memcached", "--memory-limit=64", "-o", "modern", "-v"]
                                .map(String::from)
                                .to_vec(),
                        ),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
            ..Default::default()
        },
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::MemcachedSpec;

    #[test]
    fn deployment_is_owned_and_sized() {
        let mut mc = Memcached::new("sample", MemcachedSpec { size: Some(2) });
        mc.metadata.namespace = Some("default".into());
        mc.metadata.uid = Some("uid-123".into());

        let dep = deployment_for(&mc).expect("deployment");
        let owner = &dep.metadata.owner_references.as_ref().unwrap()[0];
        assert_eq!(owner.kind, "Memcached");
        assert_eq!(owner.uid, "uid-123");
        assert_eq!(owner.controller, Some(true));

        let spec = dep.spec;
        assert_eq!(spec.replicas, Some(2));
        assert_eq!(
            spec.selector.match_labels.as_ref().unwrap()["app.kubernetes.io/instance"],
            "sample"
        );
        let c = &spec.template.spec.unwrap().containers[0];
        assert_eq!(c.image.as_deref(), Some(IMAGE));
        assert_eq!(c.ports.as_ref().unwrap()[0].container_port, 11211);
    }

    #[test]
    fn deployment_requires_uid_for_owner_ref() {
        let mc = Memcached::new("sample", MemcachedSpec { size: Some(1) });
        assert!(deployment_for(&mc).is_none());
    }
}
