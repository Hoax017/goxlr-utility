use std::path::PathBuf;

use anyhow::{Result, bail};

const PLUGIN_INSTALLER: &str = "com.tchelicon.goxlr.streamDeckPlugin";

/// Fixed locations only, nothing here ever comes from a client.
#[derive(Debug, Clone, Default)]
pub struct PluginLocations {
    pub apps: Vec<PathBuf>,
    pub installers: Vec<PathBuf>,
}

impl PluginLocations {
    #[cfg(target_os = "windows")]
    pub fn system() -> Self {
        let program_files: Vec<PathBuf> = ["ProgramFiles", "ProgramFiles(x86)"]
            .iter()
            .filter_map(|name| std::env::var_os(name).map(PathBuf::from))
            .collect();

        Self {
            apps: program_files
                .iter()
                .map(|p| p.join("Elgato").join("StreamDeck").join("StreamDeck.exe"))
                .collect(),
            // Shipped with the official GoXLR App
            installers: program_files
                .iter()
                .map(|p| p.join("TC-Helicon").join("GOXLR").join(PLUGIN_INSTALLER))
                .collect(),
        }
    }

    // The official plugin is Windows only
    #[cfg(not(target_os = "windows"))]
    pub fn system() -> Self {
        Self::default()
    }

    pub(super) fn installer(&self) -> Result<&PathBuf> {
        if !self.apps.iter().any(|p| p.is_file()) {
            bail!("The Stream Deck software isn't installed");
        }
        match self.installers.iter().find(|p| p.is_file()) {
            Some(installer) => Ok(installer),
            None => bail!("The Stream Deck plugin installer wasn't found"),
        }
    }

    /// Opens the official installer, the Stream Deck software then installs the plugin.
    pub fn install(&self) -> Result<()> {
        open::that_detached(self.installer()?)?;
        Ok(())
    }
}
