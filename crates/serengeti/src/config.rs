//! Command-line configuration model for the `serengeti` binary.
//!
//! [`Config`] uses the `conf` derive crate to parse CLI flags and
//! `SERENGETI_*` environment variables. Embedded SDKs should use
//! [`crate::embedded::EmbeddedConfig`] instead.

use conf::Conf;
use tracing::Level;

/// CLI and environment configuration for the Serengeti broker server.
#[derive(Conf, Debug)]
#[conf(
    env_prefix = "SERENGETI_",
    about = "High-performance MQTT 3.1.1 and 5.0 broker",
    version
)]
pub struct Config {
    #[arg(short = 'H', long = "host", env = "HOST", default_value = "0.0.0.0")]
    pub host: String,
    #[arg(short = 'p', long = "port", env = "PORT", default_value = "1883")]
    pub port: u16,
    #[arg(
        short = 'l',
        long = "log-level",
        env = "LOG_LEVEL",
        default_value = "info"
    )]
    pub log_level: String,
    #[arg(long = "log-format", env = "LOG_FORMAT", default_value = "json")]
    pub log_format: String,
    #[arg(
        short = 'b',
        long = "buffer-size",
        env = "BUFFER_SIZE",
        default_value = "524288"
    )]
    pub buffer_size: usize,
    #[arg(
        short = 'B',
        long = "socket-backlog",
        env = "SOCKET_BACKLOG",
        default_value = "1024"
    )]
    pub socket_backlog: isize,
    #[arg(
        short = 'M',
        long = "max-read-buffer-size",
        env = "MAX_READ_BUFFER_SIZE",
        default_value = "10485760"
    )]
    pub max_read_buffer_size: usize,
    #[arg(
        short = 'R',
        long = "max-retained-buffer-size",
        env = "MAX_RETAINED_BUFFER_SIZE",
        default_value = "1048576"
    )]
    pub max_retained_buffer_size: usize,
    #[arg(
        short = 'T',
        long = "message-send-timeout",
        env = "MESSAGE_SEND_TIMEOUT",
        default_value = "5"
    )]
    pub message_send_timeout: usize,
    #[arg(
        short = 'E',
        long = "max-packet-errors",
        env = "MAX_PACKET_ERRORS",
        default_value = "100"
    )]
    pub max_packet_errors: usize,
    #[arg(short = 'a', long = "enable-auth", env = "ENABLE_AUTH")]
    pub enable_auth: bool,
    #[arg(
        short = 'A',
        long = "auth-file",
        env = "AUTH_FILE",
        default_value = "auth.json"
    )]
    pub auth_file: String,
    #[arg(
        short = 's',
        long = "storage",
        env = "STORAGE",
        default_value = "memory"
    )]
    pub storage: String,
    #[arg(
        short = 'S',
        long = "storage-path",
        env = "STORAGE_PATH",
        default_value = "./broker.redb"
    )]
    pub storage_path: String,
    /// Tokio worker threads for the native multi-threaded runtime;
    /// 0 picks the default for this host. Ignored on WebAssembly,
    /// which is single-threaded.
    #[arg(
        short = 'w',
        long = "worker-threads",
        env = "WORKER_THREADS",
        default_value = "0"
    )]
    pub worker_threads: usize,
    /// Run the in-process broker smoke test (codec, routing, retained
    /// storage) and exit. Useful inside Wasm sandboxes that deny
    /// listening sockets.
    #[arg(long = "self-test", env = "SELF_TEST")]
    pub self_test: bool,
}

impl Config {
    /// Convert the configured log level string to a [`tracing::Level`].
    pub fn log_level(&self) -> Level {
        match self.log_level.to_lowercase().as_str() {
            "trace" => Level::TRACE,
            "debug" => Level::DEBUG,
            "info" => Level::INFO,
            "warn" => Level::WARN,
            "error" => Level::ERROR,
            _ => Level::INFO,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_log_level_trace() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "trace".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::TRACE);
    }

    #[test]
    fn test_config_log_level_debug() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "debug".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::DEBUG);
    }

    #[test]
    fn test_config_log_level_info() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "info".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::INFO);
    }

    #[test]
    fn test_config_log_level_warn() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "warn".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::WARN);
    }

    #[test]
    fn test_config_log_level_error() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "error".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::ERROR);
    }

    #[test]
    fn test_config_log_level_invalid_falls_back_to_info() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "invalid".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::INFO);
    }

    #[test]
    fn test_config_log_level_case_insensitive() {
        let config = Config {
            host: "0.0.0.0".to_string(),
            port: 1883,
            log_level: "INFO".to_string(),
            log_format: "json".to_string(),
            buffer_size: 262144,
            socket_backlog: 1024,
            max_read_buffer_size: 10485760,
            max_retained_buffer_size: 1048576,
            message_send_timeout: 5,
            max_packet_errors: 100,
            enable_auth: false,
            auth_file: "auth.json".to_string(),
            storage: "memory".to_string(),
            storage_path: "./broker.redb".to_string(),
            worker_threads: 0,
            self_test: false,
        };

        assert_eq!(config.log_level(), tracing::Level::INFO);
    }
}
