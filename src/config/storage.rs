//! Credential files and transactional configuration writes.

use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use secrecy::{ExposeSecret, SecretString};

use super::schema::Config;

const LEGACY_MANAGEMENT_SECRET: &str = "/run/secrets/management_token";

impl Config {
    fn management_token_path(&self) -> Result<PathBuf> {
        if let Some(path) = &self.api.token_file {
            return Ok(path.clone());
        }
        let legacy_path = Path::new(LEGACY_MANAGEMENT_SECRET);
        if legacy_path
            .try_exists()
            .context("checking Docker management secret")?
        {
            return Ok(legacy_path.into());
        }
        Ok(self.state.directory.join("management-token"))
    }

    pub fn management_token(&self, github: &SecretString) -> Result<SecretString> {
        let path = self.management_token_path()?;
        let management = read_secret_file(&path)?;
        ensure!(
            management.expose_secret().len() >= 32,
            "management token needs at least 32 bytes"
        );
        ensure!(
            management.expose_secret() != github.expose_secret(),
            "GitHub and management credentials must be distinct"
        );
        Ok(management)
    }

    pub fn management_token_will_be_generated(&self) -> Result<bool> {
        self.can_generate_token_at(&self.management_token_path()?)
    }

    fn can_generate_token_at(&self, path: &Path) -> Result<bool> {
        Ok(self.api.token_file.is_none()
            && path == self.state.directory.join("management-token")
            && !path
                .try_exists()
                .context("checking management token state")?)
    }

    pub fn initialize_management_token(&self, github: &SecretString) -> Result<SecretString> {
        let path = self.management_token_path()?;
        if self.can_generate_token_at(&path)? {
            fs::create_dir_all(&self.state.directory)
                .context("creating manager state directory")?;
            let mut random = [0_u8; 32];
            getrandom::fill(&mut random).map_err(|error| {
                anyhow::anyhow!("generating management token from the OS: {error}")
            })?;
            let mut token_file = tempfile::NamedTempFile::new_in(&self.state.directory)
                .context("creating temporary management token file")?;
            for byte in random {
                write!(token_file, "{byte:02x}")?;
            }
            writeln!(token_file)?;
            token_file.as_file().sync_all()?;
            match token_file.persist_noclobber(&path) {
                Ok(_) => {}
                Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error).context("saving generated management token"),
            }
        }
        self.management_token(github)
    }

    pub fn write_new(&self, path: &Path) -> Result<()> {
        let data = toml::to_string_pretty(self).context("serializing setup configuration")?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        file.write_all(data.as_bytes())?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path)
            .with_context(|| format!("creating {}", path.display()))?;
        Ok(())
    }
}

pub fn read_secret_file(path: &Path) -> Result<SecretString> {
    let mut text = String::new();
    fs::File::open(path)
        .with_context(|| format!("opening credential file {}", path.display()))?
        .take(65_537)
        .read_to_string(&mut text)
        .context("credential is not readable UTF-8")?;
    let trimmed = text.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty()
        || text.len() > 65_536
        || !trimmed.bytes().all(|byte| byte.is_ascii_graphic())
    {
        bail!(
            "credential file {} must contain one nonempty printable ASCII token",
            path.display()
        );
    }
    text.truncate(trimmed.len());
    Ok(SecretString::from(text))
}
