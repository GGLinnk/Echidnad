use std::{
    io::{self, Write},
    path::PathBuf,
};

use anyhow::{Context, Result, ensure};
use echidnad_core::{GitHubTarget, Lifecycle, Resources};
#[cfg(feature = "github")]
use echidnad_github::GitHubBackend;

use crate::{
    build_manager,
    config::{Config, Pool, Trust, read_secret_file, worker_image, worker_resources},
};

pub async fn run(path: Option<PathBuf>) -> Result<()> {
    let path = path.unwrap_or_else(|| "echidnad.toml".into());
    ensure!(!path.exists(), "{} already exists", path.display());
    let mut config = Config::default();

    println!("Echidnad setup for trusted GitHub Actions workflows");
    println!(
        "Chimera runs in persistent mode. Autoscaling can add workers on eligible repository demand."
    );
    config.github.token_file = prompt(
        "GitHub manager token file",
        &config.github.token_file.display().to_string(),
    )?
    .into();
    let management_file = prompt("Management token file or automatic generation", "auto")?;
    if management_file != "auto" {
        config.api.token_file = Some(management_file.into());
    }
    let github_token = read_secret_file(&config.github.token_file)?;
    if config.api.token_file.is_some() {
        config.management_token(&github_token)?;
    }
    #[cfg(feature = "github")]
    let github = GitHubBackend::new(github_token.clone())?;
    config.docker.socket =
        prompt("Docker socket", &config.docker.socket.display().to_string())?.into();
    config.docker.instance = prompt("Manager instance", &config.docker.instance)?;

    let resources = worker_resources();
    loop {
        let name = prompt("Pool name", "default")?;
        #[cfg(feature = "github")]
        let target = select_target(&github).await?;
        #[cfg(not(feature = "github"))]
        let target = manual_target()?;
        let labels = prompt("Comma-separated runner labels", "echidnad")?
            .split(',')
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(str::to_owned)
            .collect();
        let autoscale = target.repository().is_some()
            && yes(&prompt("Scale up on repository demand? (y/n)", "n")?)?;
        let minimum = parse_number("Minimum runners", 1_u32)?;
        let maximum = parse_number("Maximum runners", minimum)?;
        let worker_image = prompt("Worker image", &worker_image())?;
        let cpu_millis = parse_number("CPU per worker, in millicores", resources.cpu_millis)?;
        let memory_mib = parse_number(
            "Memory per worker, in MiB",
            resources.memory_bytes / 1_048_576,
        )?;
        ensure!(
            yes(&prompt(
                "Approve trusted workloads with persistent execution? (y/n)",
                "n"
            )?)?,
            "setup requires explicit approval of the execution policy"
        );
        config.pools.push(Pool {
            name,
            target,
            labels,
            lifecycle: Lifecycle::Persistent,
            trust: Trust::Trusted,
            minimum,
            maximum,
            autoscale,
            worker_image,
            architecture: None,
            resources: Resources {
                cpu_millis,
                memory_bytes: memory_mib
                    .checked_mul(1_048_576)
                    .context("memory limit is too large")?,
            },
        });
        if !yes(&prompt("Add another pool? (y/n)", "n")?)? {
            break;
        }
    }

    config.validate()?;
    let manager = build_manager(config, github_token)?;
    manager
        .docker
        .host_capacity()
        .await
        .context("checking Docker connectivity")?;
    for pool in &manager.config.pools {
        manager
            .github
            .runners(&pool.target)
            .await
            .with_context(|| format!("checking read access for {}", pool.target))?;
        #[cfg(feature = "github")]
        if pool.autoscale {
            github
                .check_demand_access(&pool.target)
                .await
                .with_context(|| format!("checking workflow read access for {}", pool.target))?;
        }
    }
    println!("Runner registration write access is checked when the manager starts a worker.");
    println!("{}", toml::to_string_pretty(&manager.config)?);
    if yes(&prompt(&format!("Save {}? (y/n)", path.display()), "n")?)? {
        manager.config.write_new(&path)?;
        println!("Saved {}.", path.display());
    }
    Ok(())
}

#[cfg(feature = "github")]
async fn select_target(github: &GitHubBackend) -> Result<GitHubTarget> {
    let choice = prompt(
        "GitHub target. Enter owner/repository, an organization, r to browse repositories, o to browse organizations, or m for manual entry",
        "r",
    )?;
    let discovery = match choice.as_str() {
        "r" => github.discover_repositories().await,
        "o" => github.discover_organizations().await,
        "m" => return manual_target(),
        _ => return GitHubTarget::parse(&choice),
    };
    let suggestions = match discovery {
        Ok(suggestions) if !suggestions.targets.is_empty() => suggestions,
        Ok(_) => {
            println!("GitHub returned no selectable targets for this credential.");
            return manual_target();
        }
        Err(error) => {
            println!("GitHub discovery unavailable. {error:#}");
            return manual_target();
        }
    };
    for (index, target) in suggestions.targets.iter().enumerate() {
        println!("{:>2}  {target}", index + 1);
    }
    let label = if suggestions.more {
        "Select a number or enter a full target for a match outside the displayed results"
    } else {
        "Select a number or enter a full GitHub target"
    };
    let selection = prompt(label, "1")?;
    if let Ok(number) = selection.parse::<usize>() {
        return number
            .checked_sub(1)
            .and_then(|index| suggestions.targets.get(index))
            .cloned()
            .context("target number is outside the displayed list");
    }
    GitHubTarget::parse(&selection)
}

fn manual_target() -> Result<GitHubTarget> {
    GitHubTarget::parse(&prompt("GitHub owner/repository or organization", "")?)
}

fn prompt(label: &str, default: &str) -> Result<String> {
    print!("{label}");
    if !default.is_empty() {
        print!(" ({default})");
    }
    print!(" ");
    io::stdout().flush()?;
    let mut input = String::new();
    ensure!(io::stdin().read_line(&mut input)? > 0, "setup input closed");
    let value = input.trim();
    Ok(if value.is_empty() { default } else { value }.to_owned())
}

fn yes(value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "y" | "yes" => Ok(true),
        "n" | "no" => Ok(false),
        _ => anyhow::bail!("answer y or n"),
    }
}

fn parse_number<T>(prompt_text: &str, default: T) -> Result<T>
where
    T: std::fmt::Display + std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    prompt(prompt_text, &default.to_string())?
        .parse()
        .with_context(|| format!("invalid value for {prompt_text}"))
}
