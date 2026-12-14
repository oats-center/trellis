use super::resources::{
    validate_kv_binding, validate_store_binding, KvHandle, KvResourceHandle, StoreHandle,
    StoreResourceHandle,
};
use super::{
    BootstrapBinding, BootstrapBindingInfo, JobsResourceBinding, KvResourceBinding, ServerError,
    ServiceResourceBindings, StoreResourceBinding,
};
use crate::client::TrellisClient;
use crate::jobs::{bindings::JobsBindingError, JobsBinding, JobsRuntimeBinding};
use std::sync::Arc;

/// Runtime binding returned by the authenticated bootstrap endpoint.
#[derive(Debug, Clone, PartialEq)]
pub struct CoreBootstrapBinding {
    binding: BootstrapBinding,
    pub(super) resources: ServiceResourceBindings,
    // Normalize once per installation. A service without jobs can still connect.
    jobs: Result<(Arc<JobsBinding>, String), JobsBindingError>,
}

impl CoreBootstrapBinding {
    /// Construct a bootstrap binding from validated session and resource evidence.
    pub fn new(binding: BootstrapBinding, resources: ServiceResourceBindings) -> Self {
        let jobs = JobsRuntimeBinding::try_from(&resources)
            .map(|runtime| (Arc::new(runtime.jobs), runtime.work_stream));
        Self {
            binding,
            resources,
            jobs,
        }
    }

    pub(super) fn jobs_runtime_binding(
        &self,
    ) -> Result<&(Arc<JobsBinding>, String), JobsBindingError> {
        self.jobs.as_ref().map_err(Clone::clone)
    }

    pub(super) fn kv_binding(
        &self,
        service_name: &str,
        name: &str,
    ) -> Result<&KvResourceBinding, ServerError> {
        self.resources
            .kv
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: service_name.to_string(),
                resource_kind: "kv".to_string(),
                resource_name: name.to_string(),
            })
    }

    pub(super) fn store_binding(
        &self,
        service_name: &str,
        name: &str,
    ) -> Result<&StoreResourceBinding, ServerError> {
        self.resources
            .store
            .get(name)
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: service_name.to_string(),
                resource_kind: "store".to_string(),
                resource_name: name.to_string(),
            })
    }

    pub(super) fn jobs_binding(
        &self,
        service_name: &str,
    ) -> Result<&JobsResourceBinding, ServerError> {
        self.resources
            .jobs
            .as_ref()
            .ok_or_else(|| ServerError::MissingResourceBinding {
                service_name: service_name.to_string(),
                resource_kind: "jobs".to_string(),
                resource_name: "jobs".to_string(),
            })
    }

    pub(super) fn generated_kv_handle<T>(
        &self,
        service_name: &str,
        client: &TrellisClient,
        name: &str,
        codec: crate::client::ResourceCodec<T>,
    ) -> Result<KvHandle<T>, ServerError>
    where
        T: crate::generated::Codec + Send + 'static,
    {
        let binding = self.kv_binding(service_name, name)?;
        validate_kv_binding(service_name, name, binding)?;
        // The logical handle owns no generation: every KV call acquires a
        // suitable generation for this resource's exact subject family.
        let backend = crate::service::resources::backend::BoundKvResourceClient::managed(
            client.transport_generations(),
            binding.clone(),
            client.timeout_ms(),
        );
        Ok(KvResourceHandle::from_generated(
            name,
            binding.clone(),
            codec,
            backend,
            client.watch_availability(),
        ))
    }

    pub(super) fn store_client(
        &self,
        service_name: &str,
        client: &TrellisClient,
        name: &str,
    ) -> Result<StoreHandle, ServerError> {
        let binding = self.store_binding(service_name, name)?;
        validate_store_binding(service_name, name, binding)?;
        // The logical handle owns no generation: every store call acquires a
        // suitable generation for this resource's exact subject family.
        let backend = crate::service::resources::backend::BoundStoreResourceClient::managed(
            client.transport_generations(),
            binding.clone(),
            client.timeout_ms(),
        );
        Ok(StoreResourceHandle::new(
            service_name,
            name,
            binding.clone(),
            backend,
            client.watch_availability(),
        ))
    }
}

impl BootstrapBindingInfo for CoreBootstrapBinding {
    fn bootstrap_binding(&self) -> BootstrapBinding {
        self.binding.clone()
    }

    fn resource_bindings(&self) -> ServiceResourceBindings {
        self.resources.clone()
    }
}
