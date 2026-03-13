use crate::logfile::LogFile;
use anyhow::Result;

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

    pub async fn get_ro_log(&self, topic_name: &str, partition: i32) -> Result<LogFile> {
        let file_name = format!(
            "{}/{}-{}/00000000000000000000.log",
            self.base_dir, topic_name, partition
        );
        LogFile::new_ro(file_name).await
    }

    pub async fn get_appendable_log(&self, topic_name: &str, partition: i32) -> Result<LogFile> {
        let file_name = format!(
            "{}/{}-{}/00000000000000000000.log",
            self.base_dir, topic_name, partition
        );
        LogFile::new_appendable(file_name).await
    }
}
