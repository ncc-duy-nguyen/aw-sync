// aw-sync: Sync daemon with system tray
// Reads directly from SQLite database and syncs to remote server

use chrono::{DateTime, Utc};
use log::{error, info, warn};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tokio::runtime::Runtime;
use tray_icon::{
    menu::{Menu, MenuEvent, MenuItem},
    TrayIconBuilder,
};

mod config;
mod db_reader;
mod sync_client;

use config::SyncConfig;
use db_reader::DatabaseReader;
use sync_client::SyncClient;

const DEFAULT_SYNC_INTERVAL_SECS: u64 = 300; // 5 minutes

struct AppState {
    config: Arc<Mutex<SyncConfig>>,
    is_syncing: Arc<Mutex<bool>>,
    daemon_running: Arc<Mutex<bool>>,
    runtime: Arc<Runtime>,
}
    runtime: Arc<Runtime>,
}

fn setup_logging() {
    fern::Dispatch::new()
        .format(|out, message, record| {
            out.finish(format_args!(
                "[{}][{}] {}",
                chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
                record.level(),
                message
            ))
        })
        .level(log::LevelFilter::Info)
        .chain(std::io::stdout())
        .apply()
        .unwrap();
}

async fn run_sync_once(config: &SyncConfig) -> Result<(), Box<dyn std::error::Error>> {
    // Read from local database
    let db_reader = DatabaseReader::new(&config.db_path)?;
    
    // Get list of buckets
    let buckets = db_reader.list_buckets()?;
    info!("Found {} buckets in local database", buckets.len());
    
    // Create sync client
    let sync_client = SyncClient::new(
        &config.server_url,
        config.api_key.as_deref(),
    );
    
    let mut total_events = 0;
    
    // Sync each bucket
    for bucket_id in buckets {
        // Skip buckets not in whitelist (if configured)
        if let Some(whitelist) = &config.bucket_whitelist {
            if !whitelist.contains(&bucket_id) {
                continue;
            }
        }
        
        info!("Syncing bucket: {}", bucket_id);
        
        // Get last sync timestamp for this bucket
        let last_sync = config.get_last_sync_time(&bucket_id);
        
        // Read events from database since last sync
        let events = db_reader.get_events_since(
            &bucket_id,
            last_sync,
            config.batch_size.unwrap_or(1000),
        )?;
        
        if events.is_empty() {
            info!("  No new events for bucket: {}", bucket_id);
            continue;
        }
        
        info!("  Found {} events to sync", events.len());
        
        // Ensure bucket exists on server
        match sync_client.ensure_bucket(&bucket_id).await {
            Ok(_) => {}
            Err(e) => {
                warn!("  Failed to ensure bucket exists: {}", e);
                continue;
            }
        }
        
        // Push events to server
        match sync_client.push_events(&bucket_id, &events).await {
            Ok(_) => {
                info!("  Successfully pushed {} events", events.len());
                total_events += events.len();
                
                // Update last sync timestamp
                let now = Utc::now();
                config.update_last_sync_time(&bucket_id, now)?;
            }
            Err(e) => {
                warn!("  Failed to push events: {}", e);
            }
        }
    }
    
    info!("Sync completed: {} events synced", total_events);
    Ok(())
}

fn handle_start_sync(state: Arc<AppState>) {
    let mut daemon_running = state.daemon_running.lock().unwrap();
    
    if *daemon_running {
        info!("Sync daemon already running");
        return;
    }
    
    *daemon_running = true;
    drop(daemon_running);
    
    info!("Starting sync daemon");
    
    let state_clone = state.clone();
    thread::spawn(move || {
        loop {
            {
                let daemon_running = state_clone.daemon_running.lock().unwrap();
                if !*daemon_running {
                    info!("Sync daemon stopped");
                    break;
                }
            }
            
            info!("Running sync cycle...");
            
            let config = state_clone.config.lock().unwrap().clone();
            let result = state_clone.runtime.block_on(async {
                run_sync_once(&config).await
            });
            
            match result {
                Ok(()) => {
                    info!("Sync cycle completed successfully");
                }
                Err(e) => {
                    error!("Sync cycle failed: {}", e);
                }
            }
            
            info!("Sleeping for {} seconds", DEFAULT_SYNC_INTERVAL_SECS);
            thread::sleep(Duration::from_secs(DEFAULT_SYNC_INTERVAL_SECS));
        }
    });
}

fn handle_stop_sync(state: Arc<AppState>) {
    let mut daemon_running = state.daemon_running.lock().unwrap();
    
    if !*daemon_running {
        info!("Sync daemon not running");
        return;
    }
    
    *daemon_running = false;
    info!("Stopping sync daemon");
}

fn handle_sync_now(state: Arc<AppState>) {
    let mut is_syncing = state.is_syncing.lock().unwrap();
    
    if *is_syncing {
        warn!("Sync already in progress");
        return;
    }
    
    *is_syncing = true;
    drop(is_syncing);
    
    info!("Running sync now...");
    
    let state_clone = state.clone();
    thread::spawn(move || {
        let config = state_clone.config.lock().unwrap().clone();
        let result = state_clone.runtime.block_on(async {
            run_sync_once(&config).await
        });
        
        match result {
            Ok(()) => {
                info!("Manual sync completed successfully");
            }
            Err(e) => {
                error!("Manual sync failed: {}", e);
            }
        }
        
        *state_clone.is_syncing.lock().unwrap() = false;
    });
}

fn handle_status(state: Arc<AppState>) {
    let daemon_running = *state.daemon_running.lock().unwrap();
    let is_syncing = *state.is_syncing.lock().unwrap();
    let config = state.config.lock().unwrap();
    
    info!("=== Sync Status ===");
    info!("Daemon: {}", if daemon_running { "Running" } else { "Stopped" });
    info!("Syncing: {}", if is_syncing { "Yes" } else { "No" });
    info!("Server URL: {}", config.server_url);
    info!("Database: {}", config.db_path.display());
    
    // Show last sync times
    let sync_times = config.get_all_sync_times();
    if !sync_times.is_empty() {
        info!("Last sync times:");
        for (bucket, timestamp) in sync_times {
            info!("  {}: {}", bucket, timestamp);
        }
    }
}

fn create_tray_icon(state: Arc<AppState>) -> Result<(), Box<dyn std::error::Error>> {
    // Create menu
    let menu = Menu::new();
    
    let start_item = MenuItem::new("Start Sync", true, None);
    let stop_item = MenuItem::new("Stop Sync", true, None);
    let sync_now_item = MenuItem::new("Sync Now", true, None);
    let status_item = MenuItem::new("Show Status", true, None);
    let quit_item = MenuItem::new("Quit", true, None);
    
    menu.append(&start_item)?;
    menu.append(&stop_item)?;
    menu.append(&sync_now_item)?;
    menu.append_separator()?;
    menu.append(&status_item)?;
    menu.append_separator()?;
    menu.append(&quit_item)?;
    
    // Create icon (simple green circle)
    let icon_rgba = create_icon_image();
    let icon = image::RgbaImage::from_raw(32, 32, icon_rgba)
        .ok_or("Failed to create icon image")?;
    
    // Build tray icon
    let _tray_icon = TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip("ActivityWatch Sync")
        .with_icon(tray_icon::Icon::from_rgba(icon.to_vec(), 32, 32)?)
        .build()?;
    
    info!("Tray icon created");
    
    // Handle menu events
    let menu_channel = MenuEvent::receiver();
    
    loop {
        if let Ok(event) = menu_channel.recv() {
            let item_id = event.id.0;
            
            if item_id == start_item.id().0 {
                handle_start_sync(state.clone());
            } else if item_id == stop_item.id().0 {
                handle_stop_sync(state.clone());
            } else if item_id == sync_now_item.id().0 {
                handle_sync_now(state.clone());
            } else if item_id == status_item.id().0 {
                handle_status(state.clone());
            } else if item_id == quit_item.id().0 {
                info!("Quitting aw-sync");
                handle_stop_sync(state.clone());
                break;
            }
        }
    }
    
    Ok(())
}

fn create_icon_image() -> Vec<u8> {
    // Create a simple 32x32 green circle icon
    let mut rgba = vec![0u8; 32 * 32 * 4];
    
    for y in 0..32 {
        for x in 0..32 {
            let dx = (x as f32) - 16.0;
            let dy = (y as f32) - 16.0;
            let dist = (dx * dx + dy * dy).sqrt();
            
            let idx = (y * 32 + x) * 4;
            
            if dist < 14.0 {
                // Green color for sync
                rgba[idx] = 76;      // R
                rgba[idx + 1] = 175; // G
                rgba[idx + 2] = 80;  // B
                rgba[idx + 3] = 255; // A
            } else {
                // Transparent
                rgba[idx + 3] = 0;
            }
        }
    }
    
    rgba
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    setup_logging();
    
    info!("Starting aw-sync with system tray");
    
    // Load config
    let config = match SyncConfig::load(None) {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("Failed to load config: {}", e);
            error!("Please create a config file at ~/.config/activitywatch/aw-sync/config.toml");
            std::process::exit(1);
        }
    };
    
    // Create tokio runtime
    let runtime = Runtime::new()?;
    
    let state = Arc::new(AppState {
        config: Arc::new(Mutex::new(config)),
        is_syncing: Arc::new(Mutex::new(false)),
        daemon_running: Arc::new(Mutex::new(false)),
        runtime: Arc::new(runtime),
    });
    
    // Create and run tray icon
    create_tray_icon(state)?;
    
    Ok(())
}