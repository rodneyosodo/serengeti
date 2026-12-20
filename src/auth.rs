//! Username/password authentication and ACL-based topic authorization.
//!
//! [`AuthManager`] is immutable and cheap to clone. It is loaded from a JSON
//! [`AuthFile`] with users and per-user topic [`Permission`] rules. When
//! constructed with [`AuthManager::new`] authentication is disabled and every
//! client/operation is allowed.

use crate::error::MqttError;
use crate::utils::topic_matches;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// JSON structure loaded from an auth file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthFile {
    /// Valid username/password pairs.
    pub users: Vec<UserConfig>,
    /// Per-user topic permissions.
    pub acls: Vec<AclEntry>,
}

/// A configured username and plaintext password from the auth file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserConfig {
    /// Username presented in CONNECT.
    pub username: String,
    /// Password presented in CONNECT.
    pub password: String,
}

/// ACL entry associating a user with topic permissions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AclEntry {
    /// User these permissions apply to.
    pub username: String,
    /// Topic patterns and actions (`read`, `write`, `readwrite`/`all`).
    pub permissions: Vec<Permission>,
}

/// One topic permission rule: an MQTT topic filter and an action.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Permission {
    /// MQTT topic filter (wildcards `+`/`#` allowed).
    pub topic: String,
    /// Action name: `read`/`subscribe`, `write`/`publish`, or `readwrite`/`all`.
    pub action: String,
}

/// Immutable authentication and authorization database.
///
/// Clones share the same underlying data through an [`Arc`]. Use
/// [`AuthManager::from_file`] to enable authentication or
/// [`AuthManager::new`] to leave it disabled.
#[derive(Debug, Clone)]
pub struct AuthManager {
    inner: Arc<AuthData>,
}

/// The immutable authentication database. `AuthManager` clones share this
/// through an `Arc`, so accepting a new connection never copies the users or
/// ACL rules.
#[derive(Debug)]
struct AuthData {
    enabled: bool,
    users: HashMap<String, User>,
    /// ACL rules grouped by username, so the per-publish authorization
    /// check only scans the publishing user's own rules instead of every
    /// user's rules in the file.
    acls: HashMap<String, Vec<AclRule>>,
}

#[derive(Debug, Clone)]
struct User {
    password: String,
}

#[derive(Debug, Clone)]
struct AclRule {
    topic_pattern: String,
    can_read: bool,
    can_write: bool,
}

impl AuthManager {
    /// Create a disabled auth manager that allows all clients and topics.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(AuthData {
                enabled: false,
                users: HashMap::new(),
                acls: HashMap::new(),
            }),
        }
    }

    /// Load users and ACL rules from a Serengeti auth JSON file.
    pub fn from_file(path: &str) -> Result<Self, MqttError> {
        let content = fs::read_to_string(path)
            .map_err(|e| MqttError::ConfigError(format!("Failed to read auth file: {}", e)))?;

        let auth_file: AuthFile = serde_json::from_str(&content)
            .map_err(|e| MqttError::ConfigError(format!("Failed to parse auth file: {}", e)))?;

        let mut users = HashMap::new();
        for user_config in auth_file.users {
            users.insert(
                user_config.username.clone(),
                User {
                    password: user_config.password,
                },
            );
        }

        let mut acls: HashMap<String, Vec<AclRule>> = HashMap::new();
        for acl_entry in auth_file.acls {
            let rules = acls.entry(acl_entry.username).or_default();
            for permission in acl_entry.permissions {
                let (can_read, can_write) = match permission.action.to_lowercase().as_str() {
                    "read" => (true, false),
                    "write" => (false, true),
                    "subscribe" => (true, false),
                    "publish" => (false, true),
                    "readwrite" => (true, true),
                    "all" => (true, true),
                    _ => (false, false),
                };
                rules.push(AclRule {
                    topic_pattern: permission.topic,
                    can_read,
                    can_write,
                });
            }
        }

        info!(
            "Loaded auth config: {} users, {} ACL rules",
            users.len(),
            acls.len()
        );

        Ok(Self {
            inner: Arc::new(AuthData {
                enabled: true,
                users,
                acls,
            }),
        })
    }

    /// Whether authentication and ACL checks are enabled.
    pub fn is_enabled(&self) -> bool {
        self.inner.enabled
    }

    /// Validate a CONNECT username/password. Returns `true` when auth is
    /// disabled or the credentials match a configured user.
    pub fn authenticate(&self, username: Option<&str>, password: Option<&str>) -> bool {
        if !self.inner.enabled {
            return true;
        }

        let username = match username {
            Some(u) => u,
            None => return false,
        };

        let user = if let Some(u) = self.inner.users.get(username) {
            u
        } else {
            debug!("Authentication failed: user '{}' not found", username);
            return false;
        };

        let password = match password {
            Some(p) => p,
            None => return false,
        };

        if password == user.password {
            debug!("Authentication successful for user '{}'", username);
            true
        } else {
            debug!(
                "Authentication failed: invalid password for user '{}'",
                username
            );
            false
        }
    }

    /// Check whether `username` may publish to `topic` under its write ACLs.
    pub fn can_publish(&self, username: &str, topic: &str) -> bool {
        if !self.inner.enabled {
            return true;
        }

        for rule in self.inner.acls.get(username).into_iter().flatten() {
            if rule.can_write && topic_matches(topic, &rule.topic_pattern) {
                debug!(
                    "User '{}' can publish to '{}' (matched ACL pattern '{}')",
                    username, topic, rule.topic_pattern
                );
                return true;
            }
        }

        warn!(
            "User '{}' not authorized to publish to '{}'",
            username, topic
        );
        false
    }

    /// Check whether `username` may subscribe to `topic` under its read ACLs.
    pub fn can_subscribe(&self, username: &str, topic: &str) -> bool {
        if !self.inner.enabled {
            return true;
        }

        for rule in self.inner.acls.get(username).into_iter().flatten() {
            if rule.can_read && topic_matches(topic, &rule.topic_pattern) {
                debug!(
                    "User '{}' can subscribe to '{}' (matched ACL pattern '{}')",
                    username, topic, rule.topic_pattern
                );
                return true;
            }
        }

        warn!(
            "User '{}' not authorized to subscribe to '{}'",
            username, topic
        );
        false
    }
}

impl Default for AuthManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_auth_manager_disabled() {
        let auth = AuthManager::new();
        assert!(!auth.is_enabled());
        assert!(auth.authenticate(None, None));
        assert!(auth.can_publish("anyone", "any/topic"));
        assert!(auth.can_subscribe("anyone", "any/topic"));
    }

    #[test]
    fn test_authenticate_success() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.is_enabled());
        assert!(auth.authenticate(Some("admin"), Some("admin123")));
    }

    #[test]
    fn test_authenticate_wrong_password() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.authenticate(Some("admin"), Some("wrongpassword")));
    }

    #[test]
    fn test_authenticate_unknown_user() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.authenticate(Some("unknown"), Some("password")));
    }

    #[test]
    fn test_authenticate_missing_username() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.authenticate(None, Some("password")));
    }

    #[test]
    fn test_authenticate_missing_password() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.authenticate(Some("admin"), None));
    }

    #[test]
    fn test_can_publish_allowed() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_publish("sensor", "sensors/temperature"));
    }

    #[test]
    fn test_can_publish_denied() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.can_publish("user", "sensors/temperature"));
    }

    #[test]
    fn test_can_subscribe_allowed() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_subscribe("user", "sensors/temperature"));
    }

    #[test]
    fn test_can_subscribe_denied() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(!auth.can_subscribe("sensor", "sensors/temperature"));
    }

    #[test]
    fn test_can_publish_wildcard_match() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_publish("sensor", "sensors/any"));
    }

    #[test]
    fn test_can_subscribe_wildcard_match() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_subscribe("user", "sensors/any"));
    }

    #[test]
    fn test_permission_action_readwrite() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_publish("admin", "sensors/data"));
        assert!(auth.can_subscribe("admin", "sensors/data"));
    }

    #[test]
    fn test_permission_action_all() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        assert!(auth.can_publish("admin", "system/#"));
        assert!(auth.can_subscribe("admin", "system/#"));
    }
    #[test]
    fn test_auth_manager_clone_shares_database() {
        let auth = AuthManager::from_file("example-auth.json").unwrap();
        let cloned = auth.clone();
        assert!(Arc::ptr_eq(&auth.inner, &cloned.inner));
    }
}
