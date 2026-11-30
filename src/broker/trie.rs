use crate::protocol::types::ClientId;
use std::collections::{HashMap, HashSet};

/// Split a topic string into (current_level, remaining) without allocation.
/// `remaining` is `None` when there are no more levels, so that empty levels
/// (e.g. the trailing level of `a/`) are preserved and `a/` stays distinct from `a`.
#[inline]
fn split_first(level: &str) -> (&str, Option<&str>) {
    match level.find('/') {
        Some(pos) => (&level[..pos], Some(&level[pos + 1..])),
        None => (level, None),
    }
}

/// A node in the topic trie representing one level of the topic hierarchy
#[derive(Debug, Default)]
struct TrieNode {
    /// Clients subscribed at this exact path
    subscribers: HashSet<ClientId>,
    /// Children nodes for exact topic level matches
    children: HashMap<String, TrieNode>,
    /// Single-level wildcard '+' node
    single_wildcard: Option<Box<TrieNode>>,
    /// Multi-level wildcard '#' subscribers (terminal node)
    multi_wildcard_subscribers: HashSet<ClientId>,
}

impl TrieNode {
    fn new() -> Self {
        Self::default()
    }

    /// Insert a subscriber into the trie at this node's level
    fn insert(&mut self, remaining: Option<&str>, client_id: ClientId) {
        let Some(remaining) = remaining else {
            self.subscribers.insert(client_id);
            return;
        };

        let (current, rest) = split_first(remaining);

        match current {
            "#" => {
                self.multi_wildcard_subscribers.insert(client_id);
            }
            "+" => {
                let node = self
                    .single_wildcard
                    .get_or_insert_with(|| Box::new(TrieNode::new()));
                node.insert(rest, client_id);
            }
            _ => {
                let node = self.children.entry(current.to_string()).or_default();
                node.insert(rest, client_id);
            }
        }
    }

    /// Remove a subscriber from the trie
    fn remove(&mut self, remaining: Option<&str>, client_id: &ClientId) -> bool {
        let Some(remaining) = remaining else {
            self.subscribers.remove(client_id);
            return self.is_empty();
        };

        let (current, rest) = split_first(remaining);

        match current {
            "#" => {
                self.multi_wildcard_subscribers.remove(client_id);
            }
            "+" => {
                if let Some(node) = &mut self.single_wildcard {
                    let removed = node.remove(rest, client_id);
                    if removed {
                        self.single_wildcard = None;
                    }
                }
            }
            _ => {
                if let Some(node) = self.children.get_mut(current) {
                    let removed = node.remove(rest, client_id);
                    if removed {
                        self.children.remove(current);
                    }
                }
            }
        }

        self.is_empty()
    }

    /// Check if this node has no subscribers or children
    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
            && self.children.is_empty()
            && self.single_wildcard.is_none()
            && self.multi_wildcard_subscribers.is_empty()
    }

    /// Find all subscribers matching a publish topic
    fn find_matching(&self, remaining: Option<&str>, result: &mut HashSet<ClientId>) {
        result.extend(self.multi_wildcard_subscribers.iter().cloned());

        let Some(remaining) = remaining else {
            result.extend(self.subscribers.iter().cloned());
            return;
        };

        let (current, rest) = split_first(remaining);

        if let Some(node) = self.children.get(current) {
            node.find_matching(rest, result);
        }

        if let Some(node) = &self.single_wildcard {
            node.find_matching(rest, result);
        }
    }
}

/// Topic trie for efficient O(L) subscription matching where L is topic depth
/// Compared to O(N) where N is number of subscriptions
#[derive(Debug, Default)]
pub struct TopicTrie {
    root: TrieNode,
}

impl TopicTrie {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a subscription into the trie
    /// Time complexity: O(L) where L is the number of topic levels
    pub fn insert(&mut self, topic: &str, client_id: ClientId) {
        self.root.insert(Some(topic), client_id);
    }

    /// Remove a subscription from the trie
    /// Time complexity: O(L) where L is the number of topic levels
    pub fn remove(&mut self, topic: &str, client_id: &ClientId) {
        self.root.remove(Some(topic), client_id);
    }

    /// Find all clients subscribed to a topic (handles wildcards in subscriptions)
    /// Time complexity: O(L * B) where L is topic depth and B is branching factor
    /// In practice, B is small (usually 1-3 branches per level), making this O(L)
    /// This is much better than O(N) linear scan of all subscriptions
    pub fn find_matching(&self, topic: &str) -> Vec<ClientId> {
        let mut result = HashSet::new();
        self.root.find_matching(Some(topic), &mut result);
        result.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_match() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1".to_string());
        trie.insert("home/bedroom/temp", "client2".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client2".to_string()));

        let matches = trie.find_matching("home/livingroom/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_single_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);

        let matches = trie.find_matching("home/kitchen/temp/sensor");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multi_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/#", "client1".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home/bedroom/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("office/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_combined_wildcards() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp/#", "client1".to_string());

        let matches = trie.find_matching("home/kitchen/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multiple_subscribers() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1".to_string());
        trie.insert("home/kitchen/#", "client2".to_string());
        trie.insert("home/kitchen/temp", "client3".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 3);
        assert!(matches.contains(&"client1".to_string()));
        assert!(matches.contains(&"client2".to_string()));
        assert!(matches.contains(&"client3".to_string()));
    }

    #[test]
    fn test_root_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("#", "client1".to_string());

        let matches = trie.find_matching("anything/here");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));

        let matches = trie.find_matching("a/b/c/d");
        assert_eq!(matches.len(), 1);
    }

    #[test]
    fn test_remove_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1".to_string());
        trie.insert("home/kitchen/temp", "client2".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/kitchen/temp", &"client1".to_string());
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client2".to_string()));

        trie.remove("home/kitchen/temp", &"client2".to_string());
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_remove_wildcard_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1".to_string());
        trie.insert("home/#", "client2".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/+/temp", &"client1".to_string());
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client2".to_string()));
    }

    #[test]
    fn test_same_client_multiple_subscriptions() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1".to_string());
        trie.insert("home/kitchen/#", "client1".to_string());

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));
    }

    #[test]
    fn test_edge_case_empty_level() {
        let mut trie = TopicTrie::new();
        trie.insert("home//temp", "client1".to_string());

        let matches = trie.find_matching("home//temp");
        assert_eq!(matches.len(), 1);
        assert!(matches.contains(&"client1".to_string()));
    }

    #[test]
    fn test_performance_many_subscriptions() {
        let mut trie = TopicTrie::new();

        for i in 0..1000 {
            trie.insert(&format!("home/room{}/temp", i), format!("client{}", i));
        }
        trie.insert("home/+/temp", "wildcard_client".to_string());
        trie.insert("home/#", "catch_all".to_string());

        let matches = trie.find_matching("home/room500/temp");
        assert!(matches.contains(&"client500".to_string()));
        assert!(matches.contains(&"wildcard_client".to_string()));
        assert!(matches.contains(&"catch_all".to_string()));
        assert_eq!(matches.len(), 3);
    }

    #[test]
    fn test_trailing_slash_is_distinct_level() {
        let mut trie = TopicTrie::new();
        trie.insert("a/", "client1".to_string());
        trie.insert("a", "client2".to_string());

        assert_eq!(trie.find_matching("a/"), vec!["client1".to_string()]);
        assert_eq!(trie.find_matching("a"), vec!["client2".to_string()]);

        trie.remove("a/", &"client1".to_string());
        assert!(trie.find_matching("a/").is_empty());
        assert_eq!(trie.find_matching("a"), vec!["client2".to_string()]);
    }
}
