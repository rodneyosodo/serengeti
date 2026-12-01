use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Subscriber identifiers are reference counted so matching a publish does
/// not allocate or copy a `String` for every subscriber.
pub type SubscriberId = Arc<str>;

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
    subscribers: HashSet<SubscriberId>,
    /// Children nodes for exact topic level matches
    children: HashMap<String, TrieNode>,
    /// Single-level wildcard '+' node
    single_wildcard: Option<Box<TrieNode>>,
    /// Multi-level wildcard '#' subscribers (terminal node)
    multi_wildcard_subscribers: HashSet<SubscriberId>,
}

impl TrieNode {
    fn new() -> Self {
        Self::default()
    }

    /// Insert a subscriber into the trie at this node's level
    fn insert(&mut self, remaining: Option<&str>, client_id: SubscriberId) -> bool {
        let Some(remaining) = remaining else {
            return self.subscribers.insert(client_id);
        };

        let (current, rest) = split_first(remaining);

        match current {
            "#" => self.multi_wildcard_subscribers.insert(client_id),
            "+" => {
                let node = self
                    .single_wildcard
                    .get_or_insert_with(|| Box::new(TrieNode::new()));
                node.insert(rest, Arc::clone(&client_id))
            }
            _ => {
                let node = self.children.entry(current.to_string()).or_default();
                node.insert(rest, client_id)
            }
        }
    }

    /// Remove a subscriber from the trie
    fn remove(&mut self, remaining: Option<&str>, client_id: &str) -> (bool, bool) {
        let Some(remaining) = remaining else {
            let removed = self.subscribers.remove(client_id);
            return (removed, self.is_empty());
        };

        let (current, rest) = split_first(remaining);
        let mut removed = false;

        match current {
            "#" => {
                removed = self.multi_wildcard_subscribers.remove(client_id);
            }
            "+" => {
                if let Some(node) = &mut self.single_wildcard {
                    let (child_removed, empty) = node.remove(rest, client_id);
                    removed = child_removed;
                    if empty {
                        self.single_wildcard = None;
                    }
                }
            }
            _ => {
                if let Some(node) = self.children.get_mut(current) {
                    let (child_removed, empty) = node.remove(rest, client_id);
                    removed = child_removed;
                    if empty {
                        self.children.remove(current);
                    }
                }
            }
        }

        (removed, self.is_empty())
    }

    /// Remove every subscription belonging to one client.
    fn remove_all(&mut self, client_id: &str) -> (bool, bool) {
        let mut removed = self.subscribers.remove(client_id);
        removed |= self.multi_wildcard_subscribers.remove(client_id);

        if let Some(node) = &mut self.single_wildcard {
            let (child_removed, empty) = node.remove_all(client_id);
            removed |= child_removed;
            if empty {
                self.single_wildcard = None;
            }
        }

        let mut empty_children = Vec::new();
        for (level, node) in self.children.iter_mut() {
            let (child_removed, empty) = node.remove_all(client_id);
            removed |= child_removed;
            if empty {
                empty_children.push(level.clone());
            }
        }
        for level in empty_children {
            self.children.remove(&level);
        }

        (removed, self.is_empty())
    }

    /// Check if this node has no subscribers or children
    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
            && self.children.is_empty()
            && self.single_wildcard.is_none()
            && self.multi_wildcard_subscribers.is_empty()
    }

    /// Find all subscribers matching a publish topic
    fn find_matching(&self, remaining: Option<&str>, result: &mut Vec<SubscriberId>) {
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
    pub fn insert(&mut self, topic: &str, client_id: &str) -> bool {
        self.root.insert(Some(topic), Arc::from(client_id))
    }

    /// Remove a subscription from the trie
    /// Time complexity: O(L) where L is the number of topic levels
    pub fn remove(&mut self, topic: &str, client_id: &str) -> bool {
        self.root.remove(Some(topic), client_id).0
    }

    /// Remove every subscription owned by `client_id`. Used when a clean
    /// session disconnects or is taken over.
    pub fn remove_all(&mut self, client_id: &str) -> bool {
        self.root.remove_all(client_id).0
    }

    /// Find all clients subscribed to a topic (handles wildcards in subscriptions)
    /// Time complexity: O(L * B) where L is topic depth and B is branching factor
    /// In practice, B is small (usually 1-3 branches per level), making this O(L)
    /// This is much better than O(N) linear scan of all subscriptions
    pub fn find_matching(&self, topic: &str) -> Vec<SubscriberId> {
        let mut result = Vec::new();
        self.root.find_matching(Some(topic), &mut result);
        // Overlapping filters can produce the same subscriber more than once.
        // Sorting pointer-sized `Arc`s and deduplicating avoids allocating a
        // per-publish `HashSet`.
        result.sort_unstable();
        result.dedup();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(matches: &[SubscriberId], id: &str) -> bool {
        matches.iter().any(|m| m.as_ref() == id)
    }

    #[test]
    fn test_exact_match() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1");
        trie.insert("home/bedroom/temp", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));

        let matches = trie.find_matching("home/livingroom/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_single_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);

        let matches = trie.find_matching("home/kitchen/temp/sensor");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multi_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("office/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_combined_wildcards() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multiple_subscribers() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client2");
        trie.insert("home/kitchen/temp", "client3");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 3);
        assert!(has(&matches, "client1"));
        assert!(has(&matches, "client2"));
        assert!(has(&matches, "client3"));
    }

    #[test]
    fn test_root_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("#", "client1");

        let matches = trie.find_matching("anything/here");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("a/b/c/d");
        assert_eq!(matches.len(), 1);
    }

    #[test]
    fn test_remove_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1");
        trie.insert("home/kitchen/temp", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/kitchen/temp", "client1");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));

        trie.remove("home/kitchen/temp", "client2");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_remove_wildcard_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/#", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/+/temp", "client1");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));
    }

    #[test]
    fn test_same_client_multiple_subscriptions() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));
    }

    #[test]
    fn test_edge_case_empty_level() {
        let mut trie = TopicTrie::new();
        trie.insert("home//temp", "client1");

        let matches = trie.find_matching("home//temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));
    }

    #[test]
    fn test_performance_many_subscriptions() {
        let mut trie = TopicTrie::new();

        for i in 0..1000 {
            trie.insert(&format!("home/room{}/temp", i), &format!("client{}", i));
        }
        trie.insert("home/+/temp", "wildcard_client");
        trie.insert("home/#", "catch_all");

        let matches = trie.find_matching("home/room500/temp");
        assert!(has(&matches, "client500"));
        assert!(has(&matches, "wildcard_client"));
        assert!(has(&matches, "catch_all"));
        assert_eq!(matches.len(), 3);
    }

    #[test]
    fn test_trailing_slash_is_distinct_level() {
        let mut trie = TopicTrie::new();
        trie.insert("a/", "client1");
        trie.insert("a", "client2");

        assert!(has(&trie.find_matching("a/"), "client1"));
        assert!(has(&trie.find_matching("a"), "client2"));

        trie.remove("a/", "client1");
        assert!(trie.find_matching("a/").is_empty());
        assert!(has(&trie.find_matching("a"), "client2"));
    }
    #[test]
    fn test_remove_all_client_subscriptions() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client1");
        trie.insert("home/kitchen/temp", "client2");

        assert!(trie.remove_all("client1"));
        assert!(
            trie.find_matching("home/kitchen/temp")
                .iter()
                .all(|id| id.as_ref() != "client1")
        );
        assert!(has(&trie.find_matching("home/kitchen/temp"), "client2"));
        assert!(!trie.remove_all("missing"));
    }
}
