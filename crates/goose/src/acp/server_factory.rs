use crate::acp::server::{AcpProviderFactory, GooseAcpAgent, GooseAcpAgentOptions};
use crate::agents::delegation_profile::DelegationProfileCatalog;
use crate::agents::GoosePlatform;
use crate::scheduler_trait::SchedulerTrait;
use crate::session::SessionManager;
use crate::source_roots::SourceRoot;
use anyhow::Result;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::info;

pub struct AcpServerFactoryConfig {
    pub builtins: Vec<String>,
    pub data_dir: std::path::PathBuf,
    pub config_dir: std::path::PathBuf,
    pub goose_platform: GoosePlatform,
    pub additional_source_roots: Vec<SourceRoot>,
}

pub struct AcpServer {
    config: AcpServerFactoryConfig,
    scheduler: OnceCell<Arc<dyn SchedulerTrait>>,
    platform_tools_enabled: bool,
    delegation_profiles: DelegationProfileCatalog,
    profile_validation: OnceCell<()>,
}

impl AcpServer {
    pub fn new(config: AcpServerFactoryConfig) -> Self {
        Self {
            config,
            scheduler: OnceCell::new(),
            platform_tools_enabled: true,
            delegation_profiles: DelegationProfileCatalog::default(),
            profile_validation: OnceCell::new(),
        }
    }

    pub fn without_platform_tools(mut self) -> Self {
        self.platform_tools_enabled = false;
        self
    }

    pub fn with_delegation_profiles(mut self, profiles: DelegationProfileCatalog) -> Self {
        self.delegation_profiles = profiles;
        self.profile_validation = OnceCell::new();
        self
    }

    async fn scheduler(&self) -> Result<Arc<dyn SchedulerTrait>> {
        let data_dir = self.config.data_dir.clone();
        self.scheduler
            .get_or_try_init(|| async move {
                let session_manager = Arc::new(SessionManager::new(data_dir.clone()));
                let schedule_file_path = data_dir.join("schedule.json");
                let scheduler =
                    crate::scheduler::Scheduler::new(schedule_file_path, session_manager)
                        .await
                        .map(|scheduler| scheduler as Arc<dyn SchedulerTrait>)?;
                Ok(scheduler)
            })
            .await
            .cloned()
    }

    async fn configured_scheduler(&self) -> Result<Option<Arc<dyn SchedulerTrait>>> {
        if !self.platform_tools_enabled {
            return Ok(None);
        }
        self.scheduler().await.map(Some)
    }

    pub async fn validate_configuration(&self) -> Result<()> {
        self.profile_validation
            .get_or_try_init(|| self.delegation_profiles.validate_provider_configuration())
            .await
            .map(|_| ())
    }

    pub async fn create_agent(&self) -> Result<Arc<GooseAcpAgent>> {
        let config = crate::config::Config::global();
        let disable_session_naming = config.get_goose_disable_session_naming().unwrap_or(false);
        self.validate_configuration().await?;
        let scheduler = self.configured_scheduler().await?;

        let provider_factory: AcpProviderFactory =
            Arc::new(move |provider_name, extensions, working_dir| {
                Box::pin(async move {
                    match working_dir {
                        Some(working_dir) => {
                            crate::providers::create_with_working_dir(
                                &provider_name,
                                extensions,
                                working_dir,
                            )
                            .await
                        }
                        None => crate::providers::create(&provider_name, extensions).await,
                    }
                })
            });

        let agent = GooseAcpAgent::new_with_delegation_profiles(
            GooseAcpAgentOptions {
                provider_factory,
                builtins: self.config.builtins.clone(),
                data_dir: self.config.data_dir.clone(),
                config_dir: self.config.config_dir.clone(),
                disable_session_naming,
                goose_platform: self.config.goose_platform.clone(),
                additional_source_roots: self.config.additional_source_roots.clone(),
                scheduler,
            },
            self.delegation_profiles.clone(),
        )
        .await?;
        info!("Created new ACP agent");

        Ok(Arc::new(agent))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn test_server(data_dir: std::path::PathBuf) -> AcpServer {
        AcpServer::new(AcpServerFactoryConfig {
            builtins: Vec::new(),
            config_dir: data_dir.join("config"),
            data_dir,
            goose_platform: GoosePlatform::GooseCli,
            additional_source_roots: Vec::new(),
        })
    }

    #[tokio::test]
    async fn platform_tools_are_enabled_by_default() {
        let data_dir = tempfile::tempdir().unwrap();
        let server = test_server(data_dir.path().to_path_buf());

        assert!(server.configured_scheduler().await.unwrap().is_some());
        assert!(server.scheduler.get().is_some());
    }

    #[tokio::test]
    async fn disabling_platform_tools_does_not_initialize_the_scheduler() {
        let data_dir = tempfile::tempdir().unwrap();
        let server = test_server(data_dir.path().to_path_buf()).without_platform_tools();

        assert!(server.configured_scheduler().await.unwrap().is_none());
        assert!(server.scheduler.get().is_none());
    }

    #[tokio::test]
    async fn invalid_profile_configuration_fails_before_scheduler_initialization() {
        let data_dir = tempfile::tempdir().unwrap();
        let profile_path = data_dir.path().join("invalid-provider.yaml");
        fs::write(
            &profile_path,
            r#"version: 1.0.0
title: Survey
description: Test profile
instructions: Survey carefully.
settings:
  goose_provider: definitely-not-a-provider
  goose_model: deployment-specific-model
  max_turns: 4
"#,
        )
        .unwrap();
        let binding = format!("survey={}", profile_path.display())
            .parse()
            .unwrap();
        let profiles = DelegationProfileCatalog::load(vec![binding]).unwrap();
        let server = test_server(data_dir.path().to_path_buf()).with_delegation_profiles(profiles);

        let error = server
            .create_agent()
            .await
            .err()
            .expect("unknown provider unexpectedly passed startup validation");

        assert!(error.to_string().contains("definitely-not-a-provider"));
        assert!(server.scheduler.get().is_none());
    }
}
