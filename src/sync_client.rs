// HTTP client for syncing to ActivityWatch server

use aw_models::{Bucket, Event};
use reqwest::Client;
use serde_json::json;
use std::collections::HashMap;

pub struct SyncClient {
    client: Client,
    server_url: String,
    api_key: Option<String>,
}

impl SyncClient {
    pub fn new(server_url: &str, api_key: Option<&str>) -> Self {
        Self {
            client: Client::new(),
            server_url: server_url.trim_end_matches('/').to_string(),
            api_key: api_key.map(String::from),
        }
    }
    
    /// Ensure bucket exists on server
    pub async fn ensure_bucket(&self, bucket_id: &str) -> Result<(), Box<dyn std::error::Error>> {
        // Try to get bucket
        let url = format!("{}/api/0/buckets/{}", self.server_url, bucket_id);
        
        let mut request = self.client.get(&url);
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        
        let response = request.send().await?;
        
        if response.status().is_success() {
            // Bucket already exists
            return Ok(());
        }
        
        // Bucket doesn't exist, create it
        // Note: We create a minimal bucket, server will handle the rest
        let bucket = json!({
            "id": bucket_id,
            "type": "unknown",
            "client": "aw-sync",
            "hostname": "synced",
        });
        
        let url = format!("{}/api/0/buckets/{}", self.server_url, bucket_id);
        let mut request = self.client.post(&url).json(&bucket);
        
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        
        let response = request.send().await?;
        
        if !response.status().is_success() {
            return Err(format!("Failed to create bucket: {}", response.status()).into());
        }
        
        Ok(())
    }
    
    /// Push events to server
    pub async fn push_events(
        &self,
        bucket_id: &str,
        events: &[Event],
    ) -> Result<(), Box<dyn std::error::Error>> {
        if events.is_empty() {
            return Ok(());
        }
        
        let url = format!("{}/api/0/buckets/{}/events", self.server_url, bucket_id);
        
        let mut request = self.client.post(&url).json(events);
        
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        
        let response = request.send().await?;
        
        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(format!("Failed to push events: {} - {}", status, text).into());
        }
        
        Ok(())
    }
    
    /// Get buckets from server
    pub async fn get_buckets(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let url = format!("{}/api/0/buckets", self.server_url);
        
        let mut request = self.client.get(&url);
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        
        let response = request.send().await?;
        
        if !response.status().is_success() {
            return Err(format!("Failed to get buckets: {}", response.status()).into());
        }
        
        let buckets: HashMap<String, Bucket> = response.json().await?;
        Ok(buckets.keys().cloned().collect())
    }
}
