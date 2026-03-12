use anyhow::Result;
use crate::logfile::LogFile;

pub struct Broker {
    base_dir: String,
    pub metadata_log_path: String,
}

impl Broker {
    pub fn new(base_dir: &str) -> Self {
        let metadata_log_path =
            format!("{}/__cluster_metadata-0/00000000000000000000.log", base_dir);
        Broker {
            base_dir: base_dir.to_string(),
            metadata_log_path,
        }
    }

    pub async fn get_log(&self, topic_name: &str, partition: i32) -> Result<LogFile> {
      let file_name = format!("{}/{}-{}/00000000000000000000.log", self.base_dir, topic_name, partition);
      LogFile::from(file_name).await
    }
}
