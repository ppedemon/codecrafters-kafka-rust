pub struct Broker {
  pub metadata_log_path: String,
}

impl Broker {
  pub fn new(metadata_log_path: &str) -> Self {
    Broker { metadata_log_path: metadata_log_path.to_string() }
  }
}
