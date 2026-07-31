use crate::recipe::read_recipe_file_content::read_recipe_file;
use crate::recipe::validate_recipe::validate_recipe_template_from_file;
use crate::recipe::Recipe;
use anyhow::{bail, Context, Result};
use goose_sdk_types::custom_requests::{SourceEntry, SourceType};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DelegationProfileBinding {
    name: String,
    path: PathBuf,
}

impl DelegationProfileBinding {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl FromStr for DelegationProfileBinding {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, path) = value
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("delegation profile must use NAME=PATH syntax"))?;
        if name.is_empty()
            || !name
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || "._-".contains(character))
        {
            bail!(
                "delegation profile name must contain only ASCII letters, numbers, '.', '_', or '-'"
            );
        }
        if path.is_empty() {
            bail!("delegation profile path must not be empty");
        }

        Ok(Self {
            name: name.to_string(),
            path: PathBuf::from(path),
        })
    }
}

#[derive(Clone, Debug)]
pub struct DelegationProfile {
    name: String,
    path: PathBuf,
    recipe: Recipe,
}

impl DelegationProfile {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn recipe(&self) -> &Recipe {
        &self.recipe
    }

    pub fn provider(&self) -> &str {
        self.recipe
            .settings
            .as_ref()
            .and_then(|settings| settings.goose_provider.as_deref())
            .expect("validated delegation profile has a provider")
    }

    pub fn model(&self) -> &str {
        self.recipe
            .settings
            .as_ref()
            .and_then(|settings| settings.goose_model.as_deref())
            .expect("validated delegation profile has a model")
    }
}

#[derive(Clone, Debug, Default)]
pub struct DelegationProfileCatalog {
    profiles: Arc<BTreeMap<String, DelegationProfile>>,
}

impl DelegationProfileCatalog {
    pub fn load(bindings: Vec<DelegationProfileBinding>) -> Result<Self> {
        let mut profiles = BTreeMap::new();
        for binding in bindings {
            if profiles.contains_key(binding.name()) {
                bail!("duplicate delegation profile name {:?}", binding.name());
            }

            let recipe_file = read_recipe_file(binding.path())
                .with_context(|| format!("cannot load delegation profile {:?}", binding.name()))?;
            let recipe = validate_recipe_template_from_file(&recipe_file)
                .with_context(|| format!("invalid delegation profile {:?}", binding.name()))?;
            validate_profile_recipe(binding.name(), &recipe)?;

            profiles.insert(
                binding.name.clone(),
                DelegationProfile {
                    name: binding.name,
                    path: recipe_file.file_path,
                    recipe,
                },
            );
        }

        Ok(Self {
            profiles: Arc::new(profiles),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.profiles.is_empty()
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.profiles.keys().map(String::as_str)
    }

    pub fn get(&self, name: &str) -> Option<&DelegationProfile> {
        self.profiles.get(name)
    }

    pub fn iter(&self) -> impl Iterator<Item = &DelegationProfile> {
        self.profiles.values()
    }

    pub fn source_entries(&self) -> Vec<SourceEntry> {
        self.iter()
            .map(|profile| SourceEntry {
                source_type: SourceType::Recipe,
                name: profile.name().to_string(),
                description: profile.recipe().description.clone(),
                content: profile.recipe().instructions.clone().unwrap_or_default(),
                path: profile.path().to_string_lossy().into_owned(),
                global: true,
                writable: false,
                supporting_files: Vec::new(),
                properties: std::collections::HashMap::new(),
            })
            .collect()
    }

    pub async fn validate_provider_configuration(&self) -> Result<()> {
        let mut checked_models = BTreeSet::new();
        let mut checked_providers = BTreeSet::new();
        for profile in self.iter() {
            let identity = (profile.provider().to_string(), profile.model().to_string());
            if checked_models.insert(identity.clone()) {
                crate::model_config::model_config_from_user_config(&identity.0, &identity.1)
                    .with_context(|| {
                        format!(
                            "delegation profile {:?} cannot materialize model configuration {}/{}",
                            profile.name(),
                            identity.0,
                            identity.1
                        )
                    })?;
            }

            if checked_providers.insert(identity.0.clone()) {
                crate::providers::create(&identity.0, Vec::new())
                    .await
                    .with_context(|| {
                        format!(
                            "delegation profile {:?} cannot initialize provider {:?}",
                            profile.name(),
                            identity.0
                        )
                    })?;
            }
        }
        Ok(())
    }
}

fn validate_profile_recipe(name: &str, recipe: &Recipe) -> Result<()> {
    if recipe.title.trim().is_empty() {
        bail!("delegation profile {name:?} must have a nonempty title");
    }
    if recipe.description.trim().is_empty() {
        bail!("delegation profile {name:?} must have a nonempty description");
    }
    if recipe
        .instructions
        .as_deref()
        .is_none_or(|instructions| instructions.trim().is_empty())
    {
        bail!("delegation profile {name:?} must define role instructions");
    }
    if recipe
        .parameters
        .as_ref()
        .is_some_and(|parameters| !parameters.is_empty())
    {
        bail!("delegation profile {name:?} cannot declare parameters");
    }
    if recipe
        .extensions
        .as_ref()
        .is_some_and(|extensions| !extensions.is_empty())
    {
        bail!(
            "delegation profile {name:?} cannot declare extensions; profiles inherit the parent session extensions"
        );
    }

    let settings = recipe
        .settings
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("delegation profile {name:?} must define settings"))?;
    if settings
        .goose_provider
        .as_deref()
        .is_none_or(|provider| provider.trim().is_empty())
    {
        bail!("delegation profile {name:?} must define settings.goose_provider");
    }
    if settings
        .goose_model
        .as_deref()
        .is_none_or(|model| model.trim().is_empty())
    {
        bail!("delegation profile {name:?} must define settings.goose_model");
    }
    let max_turns = settings.max_turns.ok_or_else(|| {
        anyhow::anyhow!("delegation profile {name:?} must define settings.max_turns")
    })?;
    if max_turns == 0 || max_turns > u32::MAX as usize {
        bail!(
            "delegation profile {name:?} settings.max_turns must be between 1 and {}",
            u32::MAX
        );
    }
    if settings
        .temperature
        .is_some_and(|temperature| !temperature.is_finite() || temperature < 0.0)
    {
        bail!("delegation profile {name:?} temperature must be finite and non-negative");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn write_profile_with_model(
        directory: &TempDir,
        name: &str,
        model: &str,
        extra: &str,
    ) -> PathBuf {
        let path = directory.path().join(format!("{name}.yaml"));
        fs::write(
            &path,
            format!(
                r#"version: 1.0.0
title: {name}
description: Test profile
instructions: Review the requested material.
settings:
  goose_provider: test-provider
  goose_model: {model}
  max_turns: 7
{extra}"#
            ),
        )
        .unwrap();
        path
    }

    fn write_profile(directory: &TempDir, name: &str, extra: &str) -> PathBuf {
        write_profile_with_model(directory, name, "test-model", extra)
    }

    #[test]
    fn binding_requires_name_path_syntax() {
        assert!("survey".parse::<DelegationProfileBinding>().is_err());
        assert!("survey=".parse::<DelegationProfileBinding>().is_err());
        assert!("bad name=/tmp/profile.json"
            .parse::<DelegationProfileBinding>()
            .is_err());

        let binding = "fast-survey=profiles/survey.json"
            .parse::<DelegationProfileBinding>()
            .unwrap();
        assert_eq!(binding.name(), "fast-survey");
        assert_eq!(binding.path(), Path::new("profiles/survey.json"));
    }

    #[test]
    fn catalog_loads_and_canonicalizes_exact_profiles() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(&directory, "survey", "");
        let catalog = DelegationProfileCatalog::load(vec![DelegationProfileBinding {
            name: "survey".to_string(),
            path: path.clone(),
        }])
        .unwrap();

        let profile = catalog.get("survey").unwrap();
        assert_eq!(profile.path(), path.canonicalize().unwrap());
        assert_eq!(profile.provider(), "test-provider");
        assert_eq!(profile.model(), "test-model");
        assert_eq!(catalog.names().collect::<Vec<_>>(), vec!["survey"]);
    }

    #[test]
    fn catalog_rejects_duplicate_names() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(&directory, "survey", "");
        let binding = DelegationProfileBinding {
            name: "survey".to_string(),
            path,
        };

        let error = DelegationProfileCatalog::load(vec![binding.clone(), binding]).unwrap_err();
        assert!(error.to_string().contains("duplicate delegation profile"));
    }

    #[test]
    fn catalog_preserves_opaque_model_names() {
        let directory = TempDir::new().unwrap();
        let model = "deployment/router/model@2026-07";
        let path = write_profile_with_model(&directory, "survey", model, "");
        let binding = format!("survey={}", path.display()).parse().unwrap();

        let catalog = DelegationProfileCatalog::load(vec![binding]).unwrap();

        assert_eq!(catalog.get("survey").unwrap().model(), model);
    }

    #[test]
    fn catalog_requires_locked_execution_settings() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(
            &directory,
            "survey",
            "extensions:\n  - type: platform\n    name: developer\n",
        );

        let error = DelegationProfileCatalog::load(vec![DelegationProfileBinding {
            name: "survey".to_string(),
            path,
        }])
        .unwrap_err();
        assert!(error.to_string().contains("cannot declare extensions"));
    }

    #[test]
    fn catalog_rejects_negative_temperature() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(&directory, "survey", "  temperature: -0.1\n");

        let error = DelegationProfileCatalog::load(vec![DelegationProfileBinding {
            name: "survey".to_string(),
            path,
        }])
        .unwrap_err();

        assert!(error.to_string().contains("finite and non-negative"));
    }

    #[test]
    fn catalog_accepts_zero_temperature() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(&directory, "survey", "  temperature: 0.0\n");

        DelegationProfileCatalog::load(vec![DelegationProfileBinding {
            name: "survey".to_string(),
            path,
        }])
        .unwrap();
    }

    #[test]
    fn catalog_rejects_non_finite_temperature_values() {
        let directory = TempDir::new().unwrap();
        let path = write_profile(&directory, "survey", "");
        let catalog = DelegationProfileCatalog::load(vec![DelegationProfileBinding {
            name: "survey".to_string(),
            path,
        }])
        .unwrap();

        for temperature in [f32::NAN, f32::INFINITY] {
            let mut recipe = catalog.get("survey").unwrap().recipe().clone();
            recipe.settings.as_mut().unwrap().temperature = Some(temperature);

            let error = validate_profile_recipe("survey", &recipe).unwrap_err();
            assert!(error.to_string().contains("finite and non-negative"));
        }
    }
}
