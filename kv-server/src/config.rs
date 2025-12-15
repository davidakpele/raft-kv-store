//! Configuration for the key-value store server

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub node_id: u64,
    pub listen_addr: String,
    pub peers: Vec<String>,
}

impl ServerConfig {
    pub fn new(node_id: u64, listen_addr: String, peers: Vec<String>) -> Self {
        Self {
            node_id,
            listen_addr,
            peers,
        }
    }
}