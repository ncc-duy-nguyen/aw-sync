// Configuration management for aw-sync

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncConfig {
    /// Path to local SQLite database
    pub db_path: PathBuf,
    
    /// Remote server URL
    pub server_url: String,
    
    /// API key for authentication (optional)
    pub api_key: Option<String>,
    
    /// Buckets to sync (None = all buckets)
    pub bucket_whitelist: Option<Vec<String>>,
    
    /// Batch size for event syncing
    pub batch_size: Option<usize>,
    
    /// Last sync timestamps per bucket
    #[serde(skip)]
    pub last_sync_times: HashMap<String, DateTime<Utc>>,
    
    /// Path to state file
    #[serde(skip)]
    state_file: PathBuf,
}

impl SyncConfig {
    /// Load configuration from file or create default
    pub fn load(config_path: Option<&Path>) -> Result<Self, Box<dyn std::error::Error>> {
        let config_path = if let Some(path) = config_path {
            path.to_path_buf()
        } else {
            Self::default_config_path()?
        };
        
        let config = if config_path.exists() {
            let contents = fs::read_to_string(&config_path)?;
            let mut config: SyncConfig = toml::from_str(&contents)?;
            config.state_file = Self::state_file_path()?;
            config.load_state()?;
            config
        } else {
            let config = Self::default()?;
            config.save(&config_path)?;
            config
        };
        
        Ok(config)
    }
    
    /// Save configuration to file
    pub fn save(&self, path: &Path) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        
        let contents = toml::to_string_pretty(self)?;
        fs::write(path, contents)?;
        
        Ok(())
    }
    
    /// Default configuration
    fn default() -> Result<Self, Box<dyn std::error::Error>> {
        let db_path = Self::default_db_path()?;
        let state_file = Self::state_file_path()?;
        
        Ok(Self {
            db_path,
            server_url: "http://localhost:5600".to_string(),
            api_key: None,
            bucket_whitelist: None,
            batch_size: Some(1000),
            last_sync_times: HashMap::new(),
            state_file,
        })
    }
    
    /// Get default config path
    fn default_config_path() -> Result<PathBuf, Box<dyn std::error::Error>> {
        let config_dir = dirs::config_dir()
            .ok_or("Could not find config directory")?;
        Ok(config_dir
            .join("activitywatch")
            .join("aw-sync")
            .join("config.toml"))
    }
    
    /// Get default database path
    fn default_db_path() -> Result<PathBuf, Box<dyn std::error::Error>> {
        let data_dir = dirs::data_local_dir()
            .ok_or("Could not find data directory")?;
        
        Ok(data_dir
            .join("activitywatch")
            .join("aw-server")
            .join("aw-server.db"))
    }
    
    /// Get state file path
    fn state_file_path() -> Result<PathBuf, Box<dyn std::error::Error>> {
        let data_dir = dirs::data_local_dir()
            .ok_or("Could not find data directory")?;
        
        Ok(data_dir
            .join("activitywatch")
            .join("aw-sync")
            .join("sync_state.json"))
    }
    
    /// Load sync state from file
    fn load_state(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if !self.state_file.exists() {
            return Ok(());
        }
        
        let contents = fs::read_to_string(&self.state_file)?;
        self.last_sync_times = serde_json::from_str(&contents)?;
        
        Ok(())
    }
    
    /// Get all last sync times (for status display)
    pub fn get_all_sync_times(&self) -> HashMap<String, DateTime<Utc>> {
        self.last_sync_times.clone()
    }
    
    /// Save sync state to file
    fn save_state(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(parent) = self.state_file.parent() {
            fs::create_dir_all(parent)?;
        }
        
        let contents = serde_json::to_string_pretty(&self.last_sync_times)?;
        fs::write(&self.state_file, contents)?;
        
        Ok(())
    }
    
    /// Get last sync time for a bucket
    pub fn get_last_sync_time(&self, bucket_id: &str) -> Option<DateTime<Utc>> {
        self.last_sync_times.get(bucket_id).copied()
    }
    
    /// Update last sync time for a bucket
    pub fn update_last_sync_time(
        &self,
        bucket_id: &str,
        time: DateTime<Utc>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut times = self.last_sync_times.clone();
        times.insert(bucket_id.to_string(), time);
        
        let contents = serde_json::to_string_pretty(&times)?;
        if let Some(parent) = self.state_file.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&self.state_file, contents)?;
        
        Ok(())
    }
}
