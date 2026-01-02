// Direct SQLite database reader for ActivityWatch

use aw_models::Event;
use chrono::{DateTime, Utc};
use rusqlite::{Connection, Result as SqliteResult};
use serde_json::Value;
use std::path::Path;

pub struct DatabaseReader {
    conn: Connection,
}

impl DatabaseReader {
    /// Open database connection
    pub fn new(db_path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let conn = Connection::open(db_path)?;
        Ok(Self { conn })
    }
    
    /// List all bucket IDs
    pub fn list_buckets(&self) -> Result<Vec<String>, Box<dyn std::error::Error>> {
        let mut stmt = self.conn.prepare("SELECT id FROM buckets")?;
        let buckets = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<SqliteResult<Vec<_>>>()?;
        
        Ok(buckets)
    }
    
    /// Get event count for a bucket
    pub fn get_event_count(&self, bucket_id: &str) -> Result<i64, Box<dyn std::error::Error>> {
        let bucketrow_id = self.get_bucket_rowid(bucket_id)?;
        
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM events WHERE bucketrow = ?",
            [bucketrow_id],
            |row| row.get(0),
        )?;
        
        Ok(count)
    }
    
    /// Get events since a specific time
    pub fn get_events_since(
        &self,
        bucket_id: &str,
        since: Option<DateTime<Utc>>,
        limit: usize,
    ) -> Result<Vec<Event>, Box<dyn std::error::Error>> {
        let bucketrow_id = self.get_bucket_rowid(bucket_id)?;
        
        let query = if since.is_some() {
            "SELECT id, timestamp, duration, datastr 
             FROM events 
             WHERE bucketrow = ? AND timestamp >= ? 
             ORDER BY timestamp ASC 
             LIMIT ?"
        } else {
            "SELECT id, timestamp, duration, datastr 
             FROM events 
             WHERE bucketrow = ? 
             ORDER BY timestamp ASC 
             LIMIT ?"
        };
        
        let mut stmt = self.conn.prepare(query)?;
        
        let events = if let Some(since_time) = since {
            stmt.query_map(
                rusqlite::params![
                    bucketrow_id,
                    since_time.to_rfc3339(),
                    limit as i64
                ],
                parse_event_row,
            )?
        } else {
            stmt.query_map(
                rusqlite::params![bucketrow_id, limit as i64],
                parse_event_row,
            )?
        };
        
        let events = events.collect::<SqliteResult<Vec<_>>>()?;
        Ok(events)
    }
    
    /// Get bucket row ID (internal database ID)
    fn get_bucket_rowid(&self, bucket_id: &str) -> Result<i64, Box<dyn std::error::Error>> {
        let rowid: i64 = self.conn.query_row(
            "SELECT rowid FROM buckets WHERE id = ?",
            [bucket_id],
            |row| row.get(0),
        )?;
        
        Ok(rowid)
    }
}

/// Parse event from database row
fn parse_event_row(row: &rusqlite::Row) -> SqliteResult<Event> {
    let id: Option<i64> = row.get(0)?;
    let timestamp: String = row.get(1)?;
    let duration: f64 = row.get(2)?;
    let datastr: String = row.get(3)?;
    
    let timestamp = DateTime::parse_from_rfc3339(&timestamp)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| rusqlite::Error::InvalidQuery)?;
    
    let data: Value = serde_json::from_str(&datastr)
        .map_err(|_| rusqlite::Error::InvalidQuery)?;
    
    Ok(Event {
        id: id.map(|i| i.to_string()),
        timestamp,
        duration: chrono::Duration::milliseconds((duration * 1000.0) as i64),
        data,
    })
}
